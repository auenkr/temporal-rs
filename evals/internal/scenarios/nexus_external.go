package scenarios

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	nexus "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/types/known/durationpb"
)

// One loopback receiver per replacement. No workflow worker polls these endpoints.
type historyNexusLoopback struct {
	id, callback string
	control      string
	server       *httptest.Server
	tokens       chan string
	canceled     chan struct{}
	mu           sync.Mutex
	hits         map[string]int
	invalid      string
	tlsCalls     int
	endpointID   string
}

func newExternalNexus(ctx context.Context, env *Env) (*historyNexusLoopback, error) {
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return nil, err
	}
	return startNexusLoopback(ctx, env, "http://127.0.0.1:7243/callback/"+env.Namespace+"/"+desc.GetNamespaceInfo().GetId(), true)
}

func startNexusLoopback(ctx context.Context, env *Env, callback string, cancelHeader bool) (*historyNexusLoopback, error) {
	f := &historyNexusLoopback{
		id: uuid.NewString(), callback: callback,
		tokens: make(chan string, 1), canceled: make(chan struct{}, 1), hits: make(map[string]int),
	}
	if cancelHeader {
		f.control = f.id
	}
	if scenario := os.Getenv("EVALS_SCENARIO"); scenario == "nexus_external_tls" || scenario == "nexus_tls_successor" {
		server, err := nexusTLSReceiver("trusted", http.HandlerFunc(f.handle), nil)
		if err != nil {
			return nil, err
		}
		f.server = server
	} else {
		f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	}
	created, err := env.Client.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexus.EndpointSpec{Name: "standalone-" + f.id, Target: &nexus.EndpointTarget{
			Variant: &nexus.EndpointTarget_External_{External: &nexus.EndpointTarget_External{Url: f.server.URL + "/fixture"}},
		}},
	})
	if err != nil {
		f.server.Close()
		return nil, err
	}
	f.endpointID = created.GetEndpoint().GetId()
	return f, nil
}

const externalPath = "/fixture/completion/"

func (f *historyNexusLoopback) handle(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1024))
	f.mu.Lock()
	defer f.mu.Unlock()
	path := r.URL.Path
	f.hits[path]++
	reject := func(reason string) {
		f.invalid = path + " " + reason
		http.Error(w, reason, http.StatusBadRequest)
	}
	if r.TLS != nil && r.TLS.HandshakeComplete {
		f.tlsCalls++
	}
	if r.Method != http.MethodPost || err != nil || f.hits[path] != 1 {
		reject("method, body or duplicate")
		return
	}
	token := r.Header.Get("Nexus-Callback-Temporal-Callback-Token")
	if path == externalPath+"capture/cancel" {
		if r.Header.Get("Nexus-Operation-Token") != "async-token" || r.Header.Get("X-Cancel-Control") != f.id || len(body) != 0 || token != "" {
			reject("cancel envelope")
			return
		}
		w.WriteHeader(http.StatusAccepted)
		f.canceled <- struct{}{}
		return
	}
	if r.URL.Query().Get("callback") != f.callback || token == "" || r.Header.Get("Nexus-Request-Id") == "" || string(body) != `"input"` {
		reject("start envelope")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	switch path {
	case externalPath + "capture":
		if r.Header.Get("X-Cancel-Control") != f.control || r.Header.Get("Operation-Timeout") == "" {
			reject("start headers")
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"state":"running","token":"async-token"}`)
		f.tokens <- token
	case externalPath + "sync":
		_, _ = io.WriteString(w, `"loopback-result"`)
	case externalPath + "redirect":
		w.Header().Set("Location", "/never")
		w.WriteHeader(http.StatusTemporaryRedirect)
	default:
		reject("unexpected destination")
	}
}

func (f *historyNexusLoopback) waitCancel(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(15 * time.Second):
		f.mu.Lock()
		defer f.mu.Unlock()
		return fmt.Errorf("missing external cancel: %s hits=%v", f.invalid, f.hits)
	case <-f.canceled:
		return nil
	}
}

func (f *historyNexusLoopback) controls(ctx context.Context, env *Env) error {
	client := env.Client.WorkflowService()
	input, err := converter.GetDefaultDataConverter().ToPayload("input")
	if err != nil {
		return err
	}
	for _, operation := range []string{"sync", "redirect"} {
		id := uuid.NewString()
		start, err := client.StartNexusOperationExecution(ctx, &wf.StartNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, RequestId: uuid.NewString(), Endpoint: "standalone-" + f.id,
			Service: "completion", Operation: operation, Input: input, ScheduleToCloseTimeout: durationpb.New(time.Minute),
		})
		if err != nil || !start.GetStarted() || start.GetRunId() == "" {
			return fmt.Errorf("%s start: %v", operation, err)
		}
		poll, cancel := context.WithTimeout(ctx, 15*time.Second)
		result, err := client.PollNexusOperationExecution(poll, &wf.PollNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, RunId: start.RunId, WaitStage: enums.NEXUS_OPERATION_WAIT_STAGE_CLOSED,
		})
		cancel()
		if err != nil || result.GetRunId() != start.RunId || result.GetWaitStage() != enums.NEXUS_OPERATION_WAIT_STAGE_CLOSED {
			return fmt.Errorf("%s did not close: %v", operation, err)
		}
		if operation == "sync" {
			var value string
			if err := converter.GetDefaultDataConverter().FromPayload(result.GetResult(), &value); err != nil || value != "loopback-result" {
				return fmt.Errorf("invalid sync result: %v", err)
			}
		} else if result.GetFailure() == nil || result.GetFailure().GetTimeoutFailureInfo() != nil {
			return fmt.Errorf("expected rejected redirect")
		}
	}
	return nil
}

func (f *historyNexusLoopback) check(from, to string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.invalid != "" || len(f.hits) != 4 || f.hits["/never"] != 0 {
		return fmt.Errorf("external requests invalid=%s hits=%v", f.invalid, f.hits)
	}
	for _, path := range []string{"capture", "capture/cancel", "sync", "redirect"} {
		if f.hits[externalPath+path] != 1 {
			return fmt.Errorf("external request count %s=%d", path, f.hits[externalPath+path])
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "nexus_external_tls" {
		if f.tlsCalls != 4 {
			return fmt.Errorf("expected four HTTPS requests, got %d", f.tlsCalls)
		}
		fmt.Printf("Nexus TLS %s->%s trusted=4 wrong=blocked foreign=blocked\n", from, to)
	}
	fmt.Printf("Nexus external %s->%s async=1 cancel=1 sync=1 redirect=1 followed=0 replay=0\n", from, to)
	return nil
}
