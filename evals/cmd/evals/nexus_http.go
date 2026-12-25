package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type nexusHTTPResult struct {
	Status                           int
	Type, Retry, State, Source, Body string
}

func recordNexusHTTP(resp *http.Response, body []byte) nexusHTTPResult {
	return nexusHTTPResult{
		Status: resp.StatusCode, Type: resp.Header.Get("Content-Type"),
		Retry: resp.Header.Get("Nexus-Request-Retryable"), State: resp.Header.Get("Nexus-Operation-State"),
		Source: resp.Header.Get("Temporal-Nexus-Failure-Source"), Body: string(body),
	}
}

func nexusHTTP(ctx context.Context, ns string) ([]nexusHTTPResult, error) {
	q := "/namespaces/" + ns + "/task-queues/echo%2Fqueue/nexus-services/"
	cb := "/namespaces/" + ns + "/nexus/callback"
	var results []nexusHTTPResult
	for _, tc := range []struct{ method, path, state, content string }{
		{"POST", "/nexus/endpoints/d2595cb3-3b21-4026-a3e8-17bc32fb2a2b/services/svc/op", "", ""},
		{"POST", "/namespaces/missing/task-queues/q/nexus-services/svc/op", "", ""},
		{"POST", q + "svc", "", ""},
		{"GET", q + "svc/op", "", ""},
		{"POST", q + "svc/op", "", "application/x-temporal-payload"},
		{"POST", cb, "", ""},
		{"POST", cb, "running", ""},
		{"POST", cb, "succeeded", ""},
		{"POST", "/nexus/callback", "succeeded", ""},
		{"POST", "/nexus/callback", "failed", ""},
		{"GET", "/nexus/callback", "", ""},
	} {
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		req, err := http.NewRequestWithContext(call, tc.method, "http://127.0.0.1:7243"+tc.path, strings.NewReader("bad"))
		if err != nil {
			cancel()
			return nil, err
		}
		if tc.state != "" {
			req.Header.Set("Nexus-Operation-State", tc.state)
		}
		if tc.content != "" {
			req.Header.Set("Content-Type", tc.content)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			cancel()
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		if err != nil {
			return nil, err
		}
		fmt.Printf("Nexus HTTP %s %s %s %d %v %q\n", tc.method, tc.path, tc.state, resp.StatusCode, resp.Header, body)
		results = append(results, recordNexusHTTP(resp, body))
	}
	return results, nil
}

// Prepare each pair of runs before the swap. Only the incoming HTTP completion
// changes implementation, and both writes are verified through History.
type httpCompletion struct {
	state string
	run   client.WorkflowRun
	token string
}

func prepareHTTPCompletions(ctx context.Context, ns string) ([]httpCompletion, error) {
	c, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	var pending []httpCompletion
	for _, state := range []string{"succeeded", "succeeded", "failed", "failed", "canceled", "canceled"} {
		run, token, completion, err := scenarios.StartNexusCompletion(ctx, c, ns, false)
		if err != nil {
			return nil, err
		}
		if strings.HasSuffix(os.Getenv("DYNAMIC_CONFIG"), "nexus-chasm.yaml") && len(completion.GetComponentRef()) == 0 {
			return nil, fmt.Errorf("expected CHASM callback for %s", state)
		}
		pending = append(pending, httpCompletion{state, run, token})
		// The endpoint table is also used by the exact Operator list comparison.
		op := c.OperatorService()
		list, err := op.ListNexusEndpoints(ctx, &operatorservice.ListNexusEndpointsRequest{Name: "completion-" + run.GetID()})
		if err != nil || len(list.GetEndpoints()) != 1 {
			return nil, fmt.Errorf("find fixture endpoint: %v, %v", list, err)
		}
		ep := list.Endpoints[0]
		if _, err := op.DeleteNexusEndpoint(ctx, &operatorservice.DeleteNexusEndpointRequest{Id: ep.Id, Version: ep.Version}); err != nil {
			return nil, err
		}
	}
	return pending, nil
}

func completeHTTPBatch(ctx context.Context, wf workflowservice.WorkflowServiceClient, ns string, pending []httpCompletion, offset int) ([]nexusHTTPResult, error) {
	return completeHTTPAt(ctx, wf, ns, pending, offset, 7243)
}

func completeHTTPAt(ctx context.Context, wf workflowservice.WorkflowServiceClient, ns string, pending []httpCompletion, offset, port int) ([]nexusHTTPResult, error) {
	var all []nexusHTTPResult
	for i := offset; i < len(pending); i += 2 {
		results, err := pending[i].complete(ctx, wf, ns, (pending[i].state == "failed") == (offset == 1), port)
		if err != nil {
			return nil, fmt.Errorf("%s callback: %w", pending[i].state, err)
		}
		all = append(all, results...)
	}
	return all, nil
}

func (c httpCompletion) complete(ctx context.Context, wf workflowservice.WorkflowServiceClient, ns string, scoped bool, port int) ([]nexusHTTPResult, error) {
	path := "/nexus/callback"
	if scoped {
		path = "/namespaces/" + ns + path
	}
	var results []nexusHTTPResult
	result := `"delivered"`
	if c.state == "failed" {
		result = `{"message":"operation failed"}`
	} else if c.state == "canceled" {
		result = `{"message":"wrapper","metadata":{"type":"nexus.OperationError","unwrap-error":"true"},"details":{"state":"canceled"},"cause":{"message":"operation canceled"}}`
	}
	for index, trial := range []struct{ path, content, body string }{
		{"/namespaces/wrong/nexus/callback", "application/json", "null"},
		{path, "application/x-temporal-payload", "bad"},
		{path, "application/json", result},
		{path, "application/json", result},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d%s", port, trial.path), strings.NewReader(trial.body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", trial.content)
		req.Header.Set("Nexus-Operation-State", "succeeded")
		if index >= 2 {
			req.Header.Set("Nexus-Operation-State", c.state)
		}
		req.Header.Set("Nexus-Operation-Token", "async-token")
		req.Header.Set("Temporal-Callback-Token", c.token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		fmt.Printf("Nexus callback %s %d %q\n", trial.path, resp.StatusCode, body)
		result := recordNexusHTTP(resp, body)
		if index == 3 && strings.HasSuffix(os.Getenv("DYNAMIC_CONFIG"), "nexus-chasm.yaml") {
			// Each side completes a different workflow. Require its own ID in
			// History's duplicate error before comparing the remaining bytes.
			const prefix = "workflow not found for ID: "
			if !strings.Contains(result.Body, prefix+c.run.GetID()+"\"") {
				return nil, fmt.Errorf("duplicate for %s: %s", c.run.GetID(), body)
			}
			result.Body = strings.Replace(result.Body, prefix+c.run.GetID(), prefix+"<workflow>", 1)
		}
		results = append(results, result)
	}
	if results[0].Status != 400 || results[1].Status != 400 || results[2].Status != 200 || results[3].Status != 404 {
		return nil, fmt.Errorf("Nexus callback statuses %+v", results)
	}
	if err := c.verify(ctx, wf, ns); err != nil {
		return nil, err
	}
	return results, nil
}

func (c httpCompletion) verify(ctx context.Context, wf workflowservice.WorkflowServiceClient, ns string) error {
	history, err := wf.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: c.run.GetID(), RunId: c.run.GetRunID()},
	})
	if err != nil {
		return err
	}
	count := 0
	for _, event := range history.GetHistory().GetEvents() {
		if attrs := event.GetNexusOperationFailedEventAttributes(); attrs != nil {
			count++
			if c.state != "failed" || attrs.Failure.GetCause().GetMessage() != "operation failed" {
				return fmt.Errorf("unexpected failure: %v", attrs)
			}
		}
		if attrs := event.GetNexusOperationCanceledEventAttributes(); attrs != nil {
			count++
			cause := attrs.Failure.GetCause()
			if c.state != "canceled" || cause.GetMessage() != "operation canceled" || cause.GetCanceledFailureInfo() == nil {
				return fmt.Errorf("unexpected cancellation: %v", attrs)
			}
		}
		if attrs := event.GetNexusOperationCompletedEventAttributes(); attrs != nil {
			count++
			want := &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(`"delivered"`)}
			if c.state != "succeeded" || !proto.Equal(attrs.Result, want) {
				return fmt.Errorf("unexpected HTTP completion payload %v", attrs.Result)
			}
		}
	}
	if count != 1 {
		return fmt.Errorf("expected exactly one Nexus completion, got %d", count)
	}
	return nil
}

// Issue paired tokens with Go and keep the same databases while replacing
// Frontend, History or both with their production Rust binaries.
func nexusHistorySwap(ctx context.Context, c *cluster.Cluster) error {
	ns := "http-" + uuid.NewString()
	sdk, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress})
	if err != nil {
		return err
	}
	defer sdk.Close()
	wf := sdk.WorkflowService()
	if _, err := wf.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	}); err != nil {
		return err
	}
	pending, err := prepareHTTPCompletions(ctx, ns)
	if err != nil {
		return err
	}
	want, err := completeHTTPBatch(ctx, wf, ns, pending, 0)
	if err != nil {
		return err
	}
	standalone, err := prepareStandaloneHTTP(ctx, ns)
	if err != nil {
		return err
	}
	if err := standalone.complete(ctx, ns, 0); err != nil {
		return fmt.Errorf("Go standalone: %w", err)
	}
	swapHistory := os.Getenv("KEEP_GO_HISTORY") != "true"
	swapFrontend := os.Getenv("KEEP_GO_FRONTEND") != "true"
	if !swapHistory && !swapFrontend {
		return fmt.Errorf("Nexus comparison must replace at least one service")
	}
	if swapHistory {
		if err := c.SwapHistory(ctx, cluster.Rust); err != nil {
			return err
		}
	}
	if swapFrontend {
		if err := c.SwapNamespaceFrontend(ctx, cluster.Rust); err != nil {
			return err
		}
	}
	reconnected, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		return err
	}
	defer reconnected.Close()
	// Health can precede membership bootstrap. Probe a read on this exact run
	// before submitting a callback whose duplicate status is under test.
	if err := awaitRestore(ctx, "Frontend reached the History owner", func(ctx context.Context) error {
		_, err := reconnected.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: pending[1].run.GetID(), RunId: pending[1].run.GetRunID()},
		})
		return err
	}); err != nil {
		return err
	}
	got, err := completeHTTPBatch(ctx, reconnected.WorkflowService(), ns, pending, 1)
	if err != nil {
		return err
	}
	for i := range want {
		if want[i] != got[i] {
			return fmt.Errorf("HTTP completion %d Go %+v Rust %+v", i, want[i], got[i])
		}
	}
	if err := standalone.complete(ctx, ns, 1); err != nil {
		return fmt.Errorf("Rust standalone: %w", err)
	}
	if swapFrontend {
		if err := c.SwapNamespaceFrontend(ctx, cluster.Go); err != nil {
			return err
		}
	}
	// Reload from storage even when Go handled both sets of History calls.
	if err := c.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	for _, op := range pending {
		if err := op.verify(ctx, wf, ns); err != nil {
			return fmt.Errorf("Go reread of %s: %w", op.state, err)
		}
	}
	if err := standalone.verify(ctx, wf, ns); err != nil {
		return err
	}
	fmt.Printf("Go reloaded all workflow and standalone outcomes after HTTP callbacks, Rust Frontend=%v History=%v\n", swapFrontend, swapHistory)
	return nil
}
