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

const inboundFrontend = "http://127.0.0.1:7243"

type inboundOperation struct {
	receiver *historyNexusLoopback
	state    enums.NexusOperationExecutionStatus
	wire     string
	token    string
	want     *h.CompleteNexusOperationChasmRequest
	key      nexusSyncKey
	snapshot nexusSyncRow
}

func NexusInbound(owner string) Scenario {
	return Scenario{Name: "nexus_inbound", Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_baseline" && os.Getenv("DBNAME") != "temporal_rust_history" {
			return fmt.Errorf("requires disposable History databases")
		}
		pairs := [][2]string{{owner, cluster.Go}}
		if owner == cluster.Rust {
			pairs = append(pairs, [2]string{owner, owner}, [2]string{cluster.Go, owner})
		}
		for _, pair := range pairs {
			if err := inboundRound(ctx, env, pair[0], pair[1]); err != nil {
				return fmt.Errorf("inbound %s->%s: %w", pair[0], pair[1], err)
			}
		}
		return nil
	}}
}

func inboundRound(ctx context.Context, env *Env, from, to string) error {
	if err := env.Cluster.SwapHistory(ctx, from); err != nil {
		return err
	}
	original := env.Cluster.PIDs()
	service := env.Client.WorkflowService()
	ns, err := service.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	callback := inboundFrontend + "/namespaces/" + env.Namespace + "/nexus/callback"
	cases := []*inboundOperation{
		{wire: "succeeded", state: enums.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED},
		{wire: "failed", state: enums.NEXUS_OPERATION_EXECUTION_STATUS_FAILED},
		{wire: "canceled", state: enums.NEXUS_OPERATION_EXECUTION_STATUS_CANCELED},
	}
	for _, op := range cases {
		op.receiver, err = startNexusLoopback(ctx, env, callback, op.wire == "canceled")
		if err != nil {
			return err
		}
		defer op.receiver.server.Close()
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
	if err := env.Cluster.SwapHistory(ctx, to); err != nil {
		return err
	}
	next := env.Cluster.PIDs()
	if next["history"] <= 0 || next["history"] == original["history"] || next["frontend"] != original["frontend"] {
		return fmt.Errorf("expected History replacement with stable Frontend")
	}
	fmt.Printf("Inbound History %s->%s pid=%d->%d frontend=%d\n", from, to, original["history"], next["history"], next["frontend"])
	client := &http.Client{
		Transport: &http.Transport{}, Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	for _, op := range cases {
		if err := op.deliver(ctx, client); err != nil {
			return fmt.Errorf("%s: %w", op.wire, err)
		}
		if err := op.verify(ctx, env); err != nil {
			return fmt.Errorf("%s live: %w", op.wire, err)
		}
		for _, peer := range cases {
			if err := peer.unchanged(ctx); err != nil {
				return fmt.Errorf("%s after %s: %w", peer.wire, op.wire, err)
			}
		}
	}
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if env.Cluster.PIDs()["history"] == next["history"] {
		return fmt.Errorf("missing cold Go reload")
	}
	for _, op := range cases {
		if err := op.verify(ctx, env); err != nil {
			return fmt.Errorf("%s cold: %w", op.wire, err)
		}
		if err := op.unchanged(ctx); err != nil {
			return err
		}
		op.receiver.mu.Lock()
		once := len(op.receiver.hits) == 1 && op.receiver.hits[externalPath+"capture"] == 1 && op.receiver.invalid == ""
		op.receiver.mu.Unlock()
		if !once {
			return fmt.Errorf("%s unexpected outbound requests", op.wire)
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

func (op *inboundOperation) deliver(ctx context.Context, client *http.Client) error {
	body := string(op.want.GetSuccess().GetData())
	if failure := op.want.GetFailure(); failure != nil {
		body = fmt.Sprintf(`{"message":%q,"metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{}}`, failure.Message)
	}
	for _, step := range []struct {
		name, url, token string
		code             int
	}{
		{"wrong namespace", inboundFrontend + "/namespaces/wrong/nexus/callback", op.token, 400},
		{"malformed token", op.receiver.callback, "malformed", 400},
		{"completion", op.receiver.callback, op.token, 200},
		{"duplicate", op.receiver.callback, op.token, 400},
		{"alternate route", inboundFrontend + "/nexus/callback", op.token, 400},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, step.url, strings.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Nexus-Operation-State", op.wire)
		req.Header.Set("Temporal-Callback-Token", step.token)
		req.Header.Set("Nexus-Operation-Token", "async-token")
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 65536))
		resp.Body.Close()
		if err != nil || resp.StatusCode != step.code {
			return fmt.Errorf("%s HTTP %d want %d: %v", step.name, resp.StatusCode, step.code, err)
		}
		if step.code == 200 {
			op.snapshot, err = op.key.read(ctx)
			if err != nil || op.snapshot.Version != 4 || op.snapshot.transition.TransitionCount != 3 {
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
