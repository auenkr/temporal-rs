package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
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
	Status                   int
	Type, Retry, State, Body string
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
		results = append(results, nexusHTTPResult{resp.StatusCode, resp.Header.Get("Content-Type"), resp.Header.Get("Nexus-Request-Retryable"), resp.Header.Get("Nexus-Operation-State"), string(body)})
	}
	return results, nil
}

// Prepare both runs before the swap. Only the incoming HTTP completion
// changes implementation, and both writes are verified through History.
type httpCompletion struct {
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
	for range 2 {
		run, token, _, err := scenarios.StartNexusCompletion(ctx, c, ns, false)
		if err != nil {
			return nil, err
		}
		pending = append(pending, httpCompletion{run, token})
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

func (c httpCompletion) complete(ctx context.Context, wf workflowservice.WorkflowServiceClient, ns string, scoped bool) ([]nexusHTTPResult, error) {
	path := "/nexus/callback"
	if scoped {
		path = "/namespaces/" + ns + path
	}
	var results []nexusHTTPResult
	for _, trial := range []struct{ path, content, body string }{
		{"/namespaces/wrong/nexus/callback", "application/json", "null"},
		{path, "application/x-temporal-payload", "bad"},
		{path, "application/json", `"delivered"`},
		{path, "application/json", `"delivered"`},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:7243"+trial.path, strings.NewReader(trial.body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", trial.content)
		req.Header.Set("Nexus-Operation-State", "succeeded")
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
		results = append(results, nexusHTTPResult{Status: resp.StatusCode, Type: resp.Header.Get("Content-Type"), Retry: resp.Header.Get("Nexus-Request-Retryable"), Body: string(body)})
	}
	if results[0].Status != 400 || results[1].Status != 400 || results[2].Status/100 != 2 {
		return nil, fmt.Errorf("Nexus callback statuses %+v", results)
	}
	history, err := wf.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: c.run.GetID(), RunId: c.run.GetRunID()},
	})
	if err != nil {
		return nil, err
	}
	count := 0
	for _, event := range history.GetHistory().GetEvents() {
		if attrs := event.GetNexusOperationCompletedEventAttributes(); attrs != nil {
			count++
			want := &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(`"delivered"`)}
			if !proto.Equal(attrs.Result, want) {
				return nil, fmt.Errorf("unexpected HTTP completion payload %v", attrs.Result)
			}
		}
	}
	if count != 1 {
		return nil, fmt.Errorf("expected exactly one Nexus completion, got %d", count)
	}
	return results, nil
}

// Issue both tokens with Go and keep the databases and workflow runs intact
// while replacing History and Frontend with their production Rust binaries.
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
	want, err := pending[0].complete(ctx, wf, ns, true)
	if err != nil {
		return err
	}
	if err := c.SwapHistory(ctx, cluster.Rust); err != nil {
		return err
	}
	if err := c.SwapNamespaceFrontend(ctx, cluster.Rust); err != nil {
		return err
	}
	reconnected, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		return err
	}
	defer reconnected.Close()
	// Health can precede membership bootstrap. Probe a read on this exact run
	// before submitting a callback whose duplicate status is under test.
	if err := awaitRestore(ctx, "Rust Frontend reached the new History owner", func(ctx context.Context) error {
		_, err := reconnected.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: pending[1].run.GetID(), RunId: pending[1].run.GetRunID()},
		})
		return err
	}); err != nil {
		return err
	}
	got, err := pending[1].complete(ctx, reconnected.WorkflowService(), ns, false)
	if err != nil {
		return err
	}
	for i := range want {
		if want[i] != got[i] {
			return fmt.Errorf("HTTP completion %d Go %+v Rust %+v", i, want[i], got[i])
		}
	}
	fmt.Println("Rust Frontend and History completed the Go-issued callback exactly once")
	return nil
}
