package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
)

// Both implementations reject inactive ownership before decoding input.
// Truncated protobuf prevents dispatch even when the owner is already active.
func probeNexusOwners(ctx context.Context, ns string, previous, target int) error {
	for port, status := range map[int]int{previous: http.StatusServiceUnavailable, target: http.StatusBadRequest} {
		path := fmt.Sprintf("http://127.0.0.1:%d/namespaces/%s/task-queues/probe/nexus-services/svc/echo", port, url.PathEscape(ns))
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader("\x80"))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/x-temporal-payload")
		req.Header.Set("xdc-redirection", "false")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != status {
			return fmt.Errorf("ownership probe on %d: HTTP %d %s, want %d: %v", port, resp.StatusCode, body, status, err)
		}
	}
	return nil
}

// A real poller receives the HTTP request through Matching. Echo the payload
// it received rather than constructing a fresh copy of the expected result.
func dispatchHTTP(ctx context.Context, wf workflowservice.WorkflowServiceClient, op operatorservice.OperatorServiceClient, ns string) ([]nexusHTTPResult, error) {
	return dispatchAt(ctx, wf, op, ns, 7243, false)
}

func dispatchAt(ctx context.Context, wf workflowservice.WorkflowServiceClient, op operatorservice.OperatorServiceClient, ns string, port int, forwarded bool) ([]nexusHTTPResult, error) {
	return dispatchTrials(ctx, wf, op, ns, port, forwarded, "")
}

func dispatchTrials(ctx context.Context, wf workflowservice.WorkflowServiceClient, op operatorservice.OperatorServiceClient, ns string, port int, forwarded bool, side string) ([]nexusHTTPResult, error) {
	extended := side != ""
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	queue := "echo/" + uuid.NewString()
	name := "echo-" + uuid.NewString()
	created, err := op.CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{Name: name, Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{
			Worker: &nexuspb.EndpointTarget_Worker{Namespace: ns, TaskQueue: queue},
		}}},
	})
	if err != nil {
		return nil, err
	}
	ep := created.GetEndpoint()
	direct := "/namespaces/" + ns + "/task-queues/" + url.PathEscape(queue) + "/nexus-services/"
	byID := "/nexus/endpoints/" + ep.Id + "/services/"
	var results []nexusHTTPResult
	observe := func(phase string, status int, message string) error {
		started := time.Now()
		return awaitRestore(ctx, "endpoint converged: "+phase, func(attempt context.Context) error {
			req, err := http.NewRequestWithContext(attempt, http.MethodPost, base+byID+"svc/echo", nil)
			if err != nil {
				return err
			}
			req.Header.Set("Request-Timeout", "1h")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != status || !strings.Contains(string(body), message) {
				return fmt.Errorf("%s: HTTP %d %q: %v", phase, resp.StatusCode, body, err)
			}
			fmt.Printf("endpoint %s HTTP %d after %s\n", phase, status, time.Since(started))
			return nil
		})
	}
	if extended {
		if err := observe("create", 400, "invalid request timeout header"); err != nil {
			return nil, err
		}
		worker := ep.Spec.Target
		external := &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_External_{External: &nexuspb.EndpointTarget_External{Url: "https://example.org"}}}
		for index, target := range []*nexuspb.EndpointTarget{external, worker} {
			updated, err := op.UpdateNexusEndpoint(ctx, &operatorservice.UpdateNexusEndpointRequest{
				Id: ep.Id, Version: ep.Version, Spec: &nexuspb.EndpointSpec{Name: name, Target: target},
			})
			if err != nil {
				return nil, err
			}
			ep = updated.Endpoint
			if err := observe([]string{"external", "worker"}[index], 400, []string{"invalid endpoint target", "invalid request timeout header"}[index]); err != nil {
				return nil, err
			}
		}
	}
	if forwarded {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+direct+"svc/echo", nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("xdc-redirection", "false")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusServiceUnavailable {
			return nil, fmt.Errorf("disabled forwarding: %d %q, %v", resp.StatusCode, body, err)
		}
		results = append(results, recordNexusHTTP(resp, body))
		if os.Getenv("NEXUS_TLS_DIR") != "" {
			req.Header.Del("xdc-redirection")
			req.Header.Set("Authorization", "Bearer rejected")
			denied, err := http.DefaultClient.Do(req)
			if err != nil {
				return nil, err
			}
			body, err := io.ReadAll(denied.Body)
			denied.Body.Close()
			if err != nil || denied.StatusCode != http.StatusForbidden || !strings.Contains(string(body), "gateway denied") {
				return nil, fmt.Errorf("unauthorized forwarding: %d %q, %v", denied.StatusCode, body, err)
			}
			results = append(results, recordNexusHTTP(denied, body))
			fmt.Println("unauthorized Nexus forwarding rejected at mTLS gateway")
		}
	}
	type dispatchTrial struct{ prefix, suffix, kind, content, body, encoding string }
	trials := []dispatchTrial{
		{direct, "", "echo", "application/json", `{"hello":"world"}`, "json/plain"},
		{byID, "", "echo", "application/octet-stream", "\x00\xffecho", "binary/plain"},
		{direct, "", "async", "application/json", "null", "json/plain"},
		{byID, "/cancel", "cancel", "", "", ""},
		{direct, "", "error", "application/json", "42", "json/plain"},
		{byID, "", "handler", "application/json", "42", "json/plain"},
		{direct, "", "failed", "application/json", "42", "json/plain"},
		{direct, "", "canceled", "application/json", "42", "json/plain"},
		{direct, "", "typed", "application/x-protobuf; message-type=echo.Message", "abc", "binary/protobuf"},
		{byID, "", "unknown", "text/plain; charset=utf-8", "hello", "unknown/nexus-content"},
	}
	if extended {
		trials = append(trials,
			dispatchTrial{direct, "/cancel?token=async%2Ftoken", "cancel", "", "", ""},
			dispatchTrial{byID, "/async-token/cancel", "cancel", "", "", ""},
			dispatchTrial{direct, "/cancel?token=ignored", "cancel", "", "", ""},
			dispatchTrial{byID, "", "links", "application/json", "42", "json/plain"},
		)
	}
	for _, trial := range trials {
		call, cancel := context.WithTimeout(ctx, 25*time.Second)
		req, err := http.NewRequestWithContext(call, http.MethodPost, base+trial.prefix+"svc/echo"+trial.suffix, strings.NewReader(trial.body))
		if err != nil {
			cancel()
			return nil, err
		}
		req.Header.Set("X-Echo", "present")
		if forwarded && os.Getenv("NEXUS_TLS_DIR") != "" {
			req.Header.Set("Authorization", nexusGatewayCredential)
		}
		req.Header.Set("Nexus-Request-Id", "request-id")
		probe := extended && (trial.kind == "echo" || trial.kind == "cancel")
		if probe {
			for _, key := range []string{"Authorization", "Cookie", "Proxy-Authorization", "X-Probe-Block-One", "X-Probe-Exact", "X-Probe-Upper", "Nexus-Probe", "Nexus-Callback-X-Probe-Exact", "X-Forwarded-For"} {
				req.Header.Set(key, "synthetic")
			}
			if trial.kind == "cancel" {
				req.Header.Set("Content-Probe", "synthetic")
			}
			req.Header.Add("X-PrObE-Multi", "first")
			req.Header.Add("x-probe-multi", "second")
			req.Header.Add("Nexus-Callback-Multi", "first")
			req.Header.Add("Nexus-Callback-Multi", "second")
		}
		expectedToken := "async-token"
		if trial.kind == "cancel" {
			if trial.suffix == "/cancel?token=async%2Ftoken" {
				expectedToken = "async/token"
			} else if trial.suffix != "/async-token/cancel" {
				req.Header.Set("Nexus-Operation-Token", expectedToken)
			}
		} else {
			req.Header.Set("Content-Type", trial.content)
			if probe {
				req.Header.Add("Content-Type", "text/plain")
			}
			req.Header.Set("Nexus-Callback-Test", "callback-value")
			if trial.kind == "links" {
				req.Header.Add("Nexus-Link", `<https://example.org/a>; type="url", <https://example.org/b>; type="url"`)
				req.Header.Add("Nexus-Link", `<https://example.org/c>; type="url"`)
			}
		}
		done := make(chan error, 1)
		var policyErr error
		go func() {
			task, err := wf.PollNexusTaskQueue(call, &workflowservice.PollNexusTaskQueueRequest{
				Namespace: ns, Identity: "http-echo", TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
			})
			if err != nil {
				done <- err
				return
			}
			input := task.GetRequest()
			if probe {
				policyErr = checkNexusHeaders(input, side, trial.kind)
			} else if _, present := input.GetHeader()["authorization"]; present {
				done <- fmt.Errorf("worker received authorization header")
				return
			}
			expectedEndpoint := ""
			if trial.prefix == byID && !forwarded {
				expectedEndpoint = name
			}
			if input.GetEndpoint() != expectedEndpoint || input.GetHeader()["x-echo"] != "present" {
				done <- fmt.Errorf("unexpected endpoint or headers")
				return
			}
			reply := &nexuspb.Response{}
			if trial.kind == "cancel" {
				if input.GetCancelOperation().GetOperationToken() != expectedToken {
					done <- fmt.Errorf("unexpected cancel")
					return
				}
				reply.Variant = &nexuspb.Response_CancelOperation{CancelOperation: &nexuspb.CancelOperationResponse{}}
			} else {
				start := input.GetStartOperation()
				if trial.kind == "links" {
					links := start.GetLinks()
					if len(links) != 3 || links[0].Url != "https://example.org/a" || links[1].Url != "https://example.org/b" || links[2].Url != "https://example.org/c" {
						done <- fmt.Errorf("unexpected links: %v", links)
						return
					}
				}
				if start.GetService() != "svc" || start.GetOperation() != "echo" || start.GetRequestId() != "request-id" ||
					start.GetCallbackHeader()["test"] != "callback-value" || string(start.GetPayload().GetMetadata()["encoding"]) != trial.encoding || string(start.GetPayload().GetData()) != trial.body {
					done <- fmt.Errorf("unexpected start")
					return
				}
				if trial.kind == "handler" {
					_, err = wf.RespondNexusTaskFailed(call, &workflowservice.RespondNexusTaskFailedRequest{
						Namespace: ns, Identity: "http-echo", TaskToken: task.TaskToken, PollerGroupId: task.PollerGroupId,
						Failure: &failurepb.Failure{Message: "retry later", FailureInfo: &failurepb.Failure_NexusHandlerFailureInfo{NexusHandlerFailureInfo: &failurepb.NexusHandlerFailureInfo{Type: "UNAVAILABLE", RetryBehavior: enumspb.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE}}},
					})
					done <- err
					return
				}
				if trial.kind == "error" {
					_, err = wf.RespondNexusTaskFailed(call, &workflowservice.RespondNexusTaskFailedRequest{
						Namespace: ns, Identity: "http-echo", TaskToken: task.TaskToken, PollerGroupId: task.PollerGroupId,
						Error: &nexuspb.HandlerError{ErrorType: "BAD_REQUEST", Failure: &nexuspb.Failure{Message: "rejected input"}},
					})
					done <- err
					return
				}
				out := &nexuspb.StartOperationResponse{Variant: &nexuspb.StartOperationResponse_SyncSuccess{
					SyncSuccess: &nexuspb.StartOperationResponse_Sync{Payload: start.Payload},
				}}
				if trial.kind == "async" {
					out.Variant = &nexuspb.StartOperationResponse_AsyncSuccess{AsyncSuccess: &nexuspb.StartOperationResponse_Async{OperationToken: "async-token"}}
				}
				if trial.kind == "failed" || trial.kind == "canceled" {
					failure := &failurepb.Failure{Message: "operation " + trial.kind, FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "Example"}}}
					if trial.kind == "canceled" {
						failure.FailureInfo = &failurepb.Failure_CanceledFailureInfo{CanceledFailureInfo: &failurepb.CanceledFailureInfo{}}
					}
					out.Variant = &nexuspb.StartOperationResponse_Failure{Failure: failure}
				}
				reply.Variant = &nexuspb.Response_StartOperation{StartOperation: out}
			}
			_, err = wf.RespondNexusTaskCompleted(call, &workflowservice.RespondNexusTaskCompletedRequest{
				Namespace: ns, Identity: "http-echo", TaskToken: task.TaskToken, PollerGroupId: task.PollerGroupId, Response: reply,
			})
			done <- err
		}()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("dispatch %s: HTTP request failed, poll %v", trial.kind, <-done)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Printf("Nexus dispatch %s %d\n", trial.kind, resp.StatusCode)
		pollErr := <-done
		cancel()
		if policyErr != nil {
			return nil, policyErr
		}
		if err != nil || pollErr != nil {
			return nil, fmt.Errorf("dispatch %s: %v, poll %v", trial.kind, err, pollErr)
		}
		if trial.kind == "echo" && (resp.StatusCode != 200 || string(body) != trial.body) {
			return nil, fmt.Errorf("echo response %d %q", resp.StatusCode, body)
		}
		results = append(results, recordNexusHTTP(resp, body))
	}
	_, err = op.DeleteNexusEndpoint(ctx, &operatorservice.DeleteNexusEndpointRequest{Id: ep.Id, Version: ep.Version})
	if extended && err == nil {
		err = observe("delete", 404, "nexus endpoint not found")
	}
	return results, err
}

func checkNexusHeaders(input *nexuspb.Request, side, kind string) error {
	filtered := os.Getenv("NEXUS_HEADER_FILTER") == "true"
	cancel := kind == "cancel"
	headers := input.GetHeader()
	var mismatches []string
	for _, key := range []string{"authorization", "cookie", "proxy-authorization", "x-probe-block-one", "x-probe-exact", "x-probe-upper", "nexus-probe", "nexus-callback-x-probe-exact", "content-probe", "x-forwarded-for", "nexus-request-id", "nexus-operation-token", "x-probe-multi", "nexus-callback-multi"} {
		want := "synthetic"
		switch key {
		case "authorization", "cookie", "proxy-authorization":
			if side == "Rust" || filtered {
				want = ""
			}
		case "x-probe-block-one", "x-probe-exact":
			if filtered {
				want = ""
			}
		case "nexus-callback-x-probe-exact":
			if !cancel || filtered {
				want = ""
			}
		case "content-probe":
			if !cancel {
				want = ""
			}
		case "x-forwarded-for", "nexus-operation-token":
			want = ""
		case "nexus-request-id":
			want = "request-id"
		case "x-probe-multi":
			want = "first"
		case "nexus-callback-multi":
			want = ""
			if cancel {
				want = "first"
			}
		}
		if value, ok := headers[key]; ok != (want != "") || value != want {
			mismatches = append(mismatches, key)
		}
	}
	if !cancel {
		callback := input.GetStartOperation().GetCallbackHeader()
		if callback["multi"] != "first" || callback["x-probe-exact"] != "synthetic" {
			mismatches = append(mismatches, "callback-map")
		}
	}
	fmt.Printf("Nexus header policy side=%s kind=%s configured=%t mismatched keys=%v\n", side, kind, filtered, mismatches)
	if len(mismatches) != 0 {
		return fmt.Errorf("unexpected worker header policy: %v", mismatches)
	}
	return nil
}
