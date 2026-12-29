package scenarios

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type inboundOperation struct {
	receiver *historyNexusLoopback
	state    enums.NexusOperationExecutionStatus
	wire     string
	token    string
	want     *h.CompleteNexusOperationChasmRequest
	key      nexusSyncKey
	snapshot nexusSyncRow
}

func NexusInbound(owner, scenario string) Scenario {
	return Scenario{Name: scenario, Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_baseline" && os.Getenv("DBNAME") != "temporal_rust_history" {
			return fmt.Errorf("requires disposable History databases")
		}
		pairs := [][2]string{{owner, cluster.Go}}
		if owner == cluster.Rust {
			pairs = append(pairs, [2]string{owner, owner}, [2]string{cluster.Go, owner})
		}
		var sender *senderHistory
		if os.Getenv("NEXUS_SENDER_SWAP") == "true" {
			sender = &senderHistory{}
			defer sender.stop()
			if err := sender.launch(ctx, owner); err != nil {
				return err
			}
		}
		for _, pair := range pairs {
			if err := inboundRound(ctx, env, pair[0], pair[1], scenario == "nexus_tls_successor", sender); err != nil {
				return fmt.Errorf("inbound %s->%s: %w", pair[0], pair[1], err)
			}
		}
		if sender != nil {
			return sender.stop()
		}
		return nil
	}}
}

func inboundRound(ctx context.Context, env *Env, from, to string, successorTLS bool, sender *senderHistory) error {
	if err := env.Cluster.SwapHistory(ctx, from); err != nil {
		return err
	}
	original := env.Cluster.PIDs()
	service := env.Client.WorkflowService()
	ns, err := service.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	callback := callbackFrontend() + "/namespaces/" + env.Namespace + "/nexus/callback"
	var cases []*inboundOperation
	defer func() {
		for _, op := range cases {
			op.receiver.server.Close()
		}
	}()
	capture := func() error {
		for _, op := range []*inboundOperation{
			{wire: "succeeded", state: enums.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED},
			{wire: "failed", state: enums.NEXUS_OPERATION_EXECUTION_STATUS_FAILED},
			{wire: "canceled", state: enums.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED},
		} {
			op.receiver, err = startNexusLoopback(ctx, env, callback, op.wire == "canceled")
			if err != nil {
				return err
			}
			cases = append(cases, op)
			op.want, err = standaloneCapture(ctx, env, op.state, &op.token, nil, true, op.receiver.id, op.receiver.tokens)
			if err != nil {
				return fmt.Errorf("%s capture: %w", op.wire, err)
			}
			op.key.ns, op.key.id, op.key.run, err = commonnexus.CompletionTarget(op.want.Completion)
			if err != nil || op.key.ns != ns.GetNamespaceInfo().GetId() || op.key.id != op.receiver.id || op.key.run == "" {
				return fmt.Errorf("%s callback target mismatch: %v", op.wire, err)
			}
			op.snapshot, err = op.key.read(ctx)
			if err != nil || op.snapshot.Version != 3 || op.snapshot.transition.TransitionCount != 2 {
				return fmt.Errorf("%s start SQL: %v", op.wire, err)
			}
		}
		if successorTLS {
			for _, role := range []string{"wrong", "foreign"} {
				if err := rejectedNexusTLS(ctx, env, role); err != nil {
					return fmt.Errorf("%s TLS rejection: %w", role, err)
				}
			}
		}
		return nil
	}
	if err := capture(); err != nil {
		return fmt.Errorf("original: %w", err)
	}
	var lost *lostAck
	var automatic *automaticCallback
	if os.Getenv("NEXUS_AUTOMATIC") == "true" {
		automatic = &automaticCallback{history: sender}
		defer automatic.close()
		if err := automatic.prepare(ctx, env, ns.GetNamespaceInfo().GetId()); err != nil {
			return fmt.Errorf("prepare automatic sender: %w", err)
		}
	}
	if os.Getenv("NEXUS_LOST_ACK") == "true" {
		if automatic == nil || sender == nil {
			return fmt.Errorf("missing isolated sender")
		}
		lost = &lostAck{automaticCallback: automatic}
		automatic = nil
	}
	continuous := cluster.ContinuousNexusTLS()
	if continuous {
		if err := continuousSwap(ctx, env, from, to, cases[0], automatic); err != nil {
			return err
		}
	} else if err := env.Cluster.SwapHistory(ctx, to); err != nil {
		return err
	}
	next := env.Cluster.PIDs()
	if next["history"] <= 0 || next["history"] == original["history"] || next["frontend"] != original["frontend"] {
		return fmt.Errorf("expected History replacement with stable Frontend")
	}
	fmt.Printf("Inbound History %s->%s pid=%d->%d frontend=%d\n", from, to, original["history"], next["history"], next["frontend"])
	if successorTLS {
		for _, op := range cases {
			if err := op.unchanged(ctx); err != nil {
				return err
			}
		}
		if err := cases[2].cancelInherited(ctx, env); err != nil {
			return fmt.Errorf("inherited HTTPS cancellation: %w", err)
		}
		if err := capture(); err != nil {
			return fmt.Errorf("successor: %w", err)
		}
	}
	if lost != nil {
		if err := lost.runProbe(ctx, env, to); err != nil {
			return fmt.Errorf("held callback: %w", err)
		}
	}
	client := &http.Client{
		Transport: &http.Transport{}, Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	liveEnv := env
	native := os.Getenv("NEXUS_NATIVE_HTTPS") == "true"
	if native {
		liveEnv, err = trustedCallback(ctx, env, client.Transport.(*http.Transport))
		if err != nil {
			return err
		}
		defer liveEnv.Client.Close()
		next["frontend"] = env.Cluster.PIDs()["frontend"]
		if next["frontend"] <= 0 || (next["frontend"] == original["frontend"]) != continuous {
			return fmt.Errorf("unexpected native TLS Frontend identity")
		}
	}
	for _, op := range cases {
		if err := op.deliver(ctx, client); err != nil {
			return fmt.Errorf("%s: %w", op.wire, err)
		}
		if err := op.verify(ctx, liveEnv); err != nil {
			return fmt.Errorf("%s live: %w", op.wire, err)
		}
		for _, peer := range cases {
			if err := peer.unchanged(ctx); err != nil {
				return fmt.Errorf("%s after %s: %w", peer.wire, op.wire, err)
			}
		}
	}
	if live := env.Cluster.PIDs(); live["history"] != next["history"] || live["frontend"] != next["frontend"] {
		return fmt.Errorf("owner changed during callbacks")
	}
	if native {
		fmt.Printf("Native HTTPS %s->%s frontend=%s trusted=%d wrongIP=blocked unknownCA=blocked grpc=verified\n", from, to, os.Getenv("FRONTEND_IMPL"), 5*len(cases))
		if !continuous {
			if err := env.Cluster.SwapQuotaFrontend(ctx, os.Getenv("FRONTEND_IMPL")); err != nil {
				return err
			}
		}
	}
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if env.Cluster.PIDs()["history"] == next["history"] {
		return fmt.Errorf("missing cold Go reload")
	}
	if continuous {
		if env.Cluster.PIDs()["frontend"] != original["frontend"] {
			return fmt.Errorf("Frontend changed at cold reload")
		}
		fmt.Printf("Continuous HTTPS %s->%s pid=%d held=before,stopped,after fresh=3 leaf=stable\n", from, to, original["frontend"])
	}
	if automatic != nil {
		if err := automatic.cold(ctx, env); err != nil {
			return fmt.Errorf("automatic cold: %w", err)
		}
		fmt.Printf("Native sender %s->%s http=503,200 retryHeaders=0 attempts=2 db=3->4 transition=2->3 cold=equal\n", from, to)
	}
	if lost != nil {
		if err := lost.coldCheck(ctx, env, from, to); err != nil {
			return fmt.Errorf("held callback cold: %w", err)
		}
	}
	for index, op := range cases {
		if err := op.verify(ctx, env); err != nil {
			return fmt.Errorf("%s cold: %w", op.wire, err)
		}
		if err := op.unchanged(ctx); err != nil {
			return err
		}
		op.receiver.mu.Lock()
		once := len(op.receiver.hits) == 1 && op.receiver.hits[externalPath+"capture"] == 1 && op.receiver.invalid == ""
		if successorTLS {
			if index == 2 {
				once = len(op.receiver.hits) == 2 && op.receiver.hits[externalPath+"capture"] == 1 &&
					op.receiver.hits[externalPath+"capture/cancel"] == 1 && op.receiver.tlsCalls == 2 && op.receiver.invalid == ""
			} else {
				once = once && op.receiver.tlsCalls == 1
			}
		}
		op.receiver.mu.Unlock()
		if !once {
			return fmt.Errorf("%s unexpected outbound requests", op.wire)
		}
		if index == 0 && os.Getenv("NEXUS_STOPPED_CALLBACK") == "true" {
			fmt.Printf("Recovered callback %s->%s retry=200 duplicate=400 db=3->4 transition=2->3 cold=equal\n", from, to)
		}
		if successorTLS {
			phase := "original"
			if index >= 3 {
				phase = "successor"
			}
			fmt.Printf("Nexus HTTPS %s->%s %s %s callback=200 rejected=4 db=%d transition=%d cold=equal\n", from, to, phase, op.wire, op.snapshot.Version, op.snapshot.transition.TransitionCount)
			continue
		}
		fmt.Printf("Nexus inbound %s->%s %s wrong=400 malformed=400 accepted=200 duplicate=400 alternate=400 db=3->4 transition=2->3 cold=equal\n", from, to, op.wire)
	}
	return nil
}

func (op *inboundOperation) unchanged(ctx context.Context) error {
	row, err := op.key.read(ctx)
	if err != nil || row.raw != op.snapshot.raw {
		return fmt.Errorf("unexpected SQL change: %v", err)
	}
	return nil
}

func (op *inboundOperation) callbackRequest(ctx context.Context, url, token string) (*http.Request, error) {
	body := string(op.want.GetSuccess().GetData())
	if failure := op.want.GetFailure(); failure != nil {
		body = fmt.Sprintf(`{"message":%q,"metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{}}`, failure.Message)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Nexus-Operation-State", op.wire)
	req.Header.Set("Temporal-Callback-Token", token)
	req.Header.Set("Nexus-Operation-Token", "async-token")
	return req, nil
}

func (op *inboundOperation) deliver(ctx context.Context, client *http.Client) error {
	for _, step := range []struct {
		name, url, token string
		code             int
	}{
		{"wrong namespace", callbackFrontend() + "/namespaces/wrong/nexus/callback", op.token, 400},
		{"malformed token", op.receiver.callback, "malformed", 400},
		{"completion", op.receiver.callback, op.token, 200},
		{"duplicate", op.receiver.callback, op.token, 400},
		{"alternate route", callbackFrontend() + "/nexus/callback", op.token, 400},
	} {
		req, err := op.callbackRequest(ctx, step.url, step.token)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 65536))
		resp.Body.Close()
		if os.Getenv("NEXUS_NATIVE_HTTPS") == "true" && (resp.TLS == nil || len(resp.TLS.VerifiedChains) == 0 || resp.Request.URL.Scheme != "https") {
			return fmt.Errorf("%s missing verified HTTPS response", step.name)
		}
		if err != nil || resp.StatusCode != step.code {
			return fmt.Errorf("%s HTTP %d want %d: %v", step.name, resp.StatusCode, step.code, err)
		}
		if step.code == 200 {
			before := op.snapshot
			op.snapshot, err = op.key.read(ctx)
			if err != nil || op.snapshot.Version != before.Version+1 || op.snapshot.transition.TransitionCount != before.transition.TransitionCount+1 {
				return fmt.Errorf("completion SQL: %v", err)
			}
		} else if err := op.unchanged(ctx); err != nil {
			return fmt.Errorf("%s: %w", step.name, err)
		}
	}
	return nil
}

func (op *inboundOperation) verify(ctx context.Context, env *Env) error {
	for _, run := range []string{op.key.run, ""} {
		desc, err := env.Client.WorkflowService().DescribeNexusOperationExecution(ctx, &wf.DescribeNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: op.key.id, RunId: run, IncludeOutcome: true,
		})
		if err != nil || desc.GetRunId() != op.key.run || desc.GetInfo().GetStatus() != op.state ||
			!proto.Equal(desc.GetResult(), op.want.GetSuccess()) || !proto.Equal(desc.GetFailure(), op.want.GetFailure()) {
			return fmt.Errorf("terminal outcome mismatch explicit=%t status=%v: %v", run != "", desc.GetInfo().GetStatus(), err)
		}
	}
	return nil
}

// The start and token belong to the old owner. The cancellation request is
// submitted only after the new History process has passed the executable check.
func (op *inboundOperation) cancelInherited(ctx context.Context, env *Env) error {
	if op.wire != "canceled" || op.receiver.endpointID == "" {
		return fmt.Errorf("expected the original cancellation case")
	}
	_, err := env.Client.WorkflowService().RequestCancelNexusOperationExecution(ctx, &wf.RequestCancelNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: op.key.id, RunId: op.key.run, RequestId: "cancel-control", Reason: cancelReason,
	})
	if err != nil {
		return err
	}
	if err := op.receiver.waitCancel(ctx); err != nil {
		return err
	}
	if err := persistedCancellation(ctx, op.key.ns, op.key.id, op.key.run, op.receiver.endpointID); err != nil {
		return err
	}
	op.snapshot, err = op.key.read(ctx)
	if err != nil || op.snapshot.Version != 5 || op.snapshot.transition.TransitionCount != 4 {
		return fmt.Errorf("unexpected cancellation acknowledgment SQL: %v", err)
	}
	fmt.Println("Nexus successor HTTPS inherited cancel attempts=1 db=3->5 transition=2->4")
	return nil
}
