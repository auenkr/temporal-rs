package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func CallbackHandoff(original string) Scenario {
	return Scenario{Name: "callback_handoff", Once: true, Run: func(ctx context.Context, env *Env) error {
		for _, name := range []string{"callback_handoff", "callback_idle"} {
			if err := callbackScenario(name, original, false).Run(ctx, env); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		return nil
	}}
}

func CallbackTimer(original string) Scenario {
	return callbackScenario("callback_timer", original, true)
}

func CallbackRetry(original string) Scenario {
	return callbackScenario("callback_retry", original, true)
}

func CallbackStart(original string) Scenario {
	return callbackScenario("callback_start", original, true)
}

func CallbackMulti(original string) Scenario {
	return callbackScenario("callback_multi", original, true)
}

func callbackScenario(name, original string, retry bool) Scenario {
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		if original != cluster.Go && name != "callback_start" {
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
		}
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		id := ns.GetNamespaceInfo().GetId()
		if name == "callback_handoff" {
			if err := rejectedUpdateCallback(ctx, env, id, original); err != nil {
				return fmt.Errorf("reapplied rejection on %s: %w", original, err)
			}
			for _, next := range []string{original, cluster.Go} {
				if err := updateCallbackHandoff(ctx, env, id, next, true); err != nil {
					return fmt.Errorf("early closure by %s: %w", next, err)
				}
			}
			for _, next := range []string{original, cluster.Go} {
				if err := concurrentUpdateCallbacks(ctx, env, id, next); err != nil {
					return fmt.Errorf("concurrent update takeover by %s: %w", next, err)
				}
			}
			for _, next := range []string{original, cluster.Go} {
				if err := updateCallbackHandoff(ctx, env, id, next, false); err != nil {
					return fmt.Errorf("update callback takeover by %s: %w", next, err)
				}
			}
		}
		input := uuid.NewString()
		workflowID := uuid.NewString()
		want := "completed:" + input
		path := "/" + uuid.NewString()
		multi := name == "callback_multi" || name == "callback_start"
		successPath := "/" + uuid.NewString()
		delivered := make(chan error, 4)
		ready := make(chan struct{})
		var attempts, successes atomic.Int32
		var verifyInvocation func(string, int32) error
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sibling := multi && r.URL.Path == successPath
			counter := &attempts
			if sibling {
				counter = &successes
			}
			attempt := counter.Add(1)
			var got string
			err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&got)
			if err == nil {
				_, err = http.ParseTime(r.Header.Get("Nexus-Operation-Start-Time"))
			}
			if err == nil {
				_, err = time.Parse(time.RFC3339Nano, r.Header.Get("Nexus-Operation-Close-Time"))
			}
			if err == nil && !strings.Contains(r.Header.Get("Nexus-Link"), "/workflows/"+workflowID+"/") {
				err = fmt.Errorf("missing workflow link in callback %q", r.Header.Get("Nexus-Link"))
			}
			if err == nil && ((!sibling && r.URL.Path != path) || r.Method != http.MethodPost || r.Header.Get("Nexus-Operation-State") != "succeeded" || got != want) {
				err = fmt.Errorf("unexpected callback %s %s state=%q result=%q", r.Method, r.URL.Path, r.Header.Get("Nexus-Operation-State"), got)
			}
			if err == nil {
				select {
				case <-ready:
					err = verifyInvocation(r.URL.Path, attempt-1)
				case <-r.Context().Done():
					err = r.Context().Err()
				}
			}
			select {
			case delivered <- err:
			default:
			}
			if retry && !sibling && attempt == 1 {
				w.Header().Set("Nexus-Request-Retryable", "true")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		server.Listener.Close()
		server.Listener, err = net.Listen("tcp", "127.0.0.1:18988")
		if err != nil {
			return err
		}
		server.Start()
		defer server.Close()
		queue := "callbacks-" + uuid.NewString()
		payload, err := converter.GetDefaultDataConverter().ToPayloads(want)
		if err != nil {
			return err
		}
		callback := func(route string) *commonpb.Callback {
			return &commonpb.Callback{Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: server.URL + route}}}
		}
		callbacks := []*commonpb.Callback{callback(path)}
		siblingURL := ""
		if multi {
			callbacks = append(callbacks, callback(successPath))
			siblingURL = server.URL + successPath
		}
		requestID := uuid.NewString()
		start, err := env.Client.WorkflowService().StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowId: workflowID, RequestId: requestID,
			WorkflowType:        &commonpb.WorkflowType{Name: "waitWorkflow"},
			TaskQueue:           &taskqueuepb.TaskQueue{Name: queue},
			CompletionCallbacks: callbacks,
		})
		if err != nil {
			return err
		}
		run := env.Client.GetWorkflow(ctx, workflowID, start.RunId)
		if name == "callback_start" {
			if err := inspectRegistration(ctx, id, run, requestID, callbacks); err != nil {
				return err
			}
		}
		verifyInvocation = func(route string, attempt int32) error {
			return inspectInvocation(ctx, id, run, server.URL, route, attempt)
		}
		close(ready)
		execution := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: start.RunId}
		idle := name == "callback_idle"
		before, after := int64(3), int64(4)
		if idle {
			// Finish the first task without commands before handing the idle run
			// to the signal writer. No SDK poller owns this queue yet.
			task, err := env.pollWorkflow(ctx, queue)
			if err != nil || !proto.Equal(task.GetWorkflowExecution(), execution) {
				return fmt.Errorf("initial callback task %v: %v", task.GetWorkflowExecution(), err)
			}
			_, err = env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: "transfer-eval",
			})
			if err != nil {
				return err
			}
			before, after = 5, 7
		}
		open, err := inspectNodes(ctx, id, run, len(callbacks))
		if err != nil {
			return err
		}
		if err := env.Cluster.SwapHistory(ctx, original); err != nil {
			return err
		}
		signalID := uuid.NewString()
		checkOpen := func() error {
			conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
			if err != nil {
				return err
			}
			defer conn.Close()
			h := historyservice.NewHistoryServiceClient(conn)
			read := func(next int64) error {
				snapshot, err := h.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: id, Execution: execution})
				if err != nil {
					return err
				}
				if snapshot.GetExecution().GetRunId() != start.RunId || snapshot.NextEventId != next || snapshot.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
					return fmt.Errorf("callback workflow changed before worker start: %v", snapshot.GetExecution())
				}
				return nil
			}
			if err := read(before); err != nil {
				return err
			}
			req := &historyservice.SignalWorkflowExecutionRequest{NamespaceId: id, SignalRequest: &workflowservice.SignalWorkflowExecutionRequest{
				Namespace: env.Namespace, WorkflowExecution: execution, SignalName: finishSignal, RequestId: signalID, Input: payload,
			}}
			var first *historyservice.SignalWorkflowExecutionResponse
			for pass := 1; pass <= 2; pass++ {
				r, err := h.SignalWorkflowExecution(ctx, req)
				if err != nil || r.GetLink() == nil || (pass == 2 && !proto.Equal(first, r)) {
					return fmt.Errorf("callback signal %s pass %d: %v %v", original, pass, r, err)
				}
				first = r
				if err := read(after); err != nil {
					return err
				}
			}
			fmt.Printf("callback signal on %s next=%d after duplicate request\n", original, after)
			return nil
		}
		if err := checkOpen(); err != nil {
			return err
		}
		guarded, err := inspectNodes(ctx, id, run, len(callbacks))
		if err != nil {
			return err
		}
		if open.shard != guarded.shard || open.epoch >= guarded.epoch || open.next != before || guarded.next != after || open.nodeBytes != guarded.nodeBytes || attempts.Load() != 0 || successes.Load() != 0 {
			return fmt.Errorf("callback handoff failed ownership or persisted state check for %s", start.RunId)
		}
		if !retry && !idle {
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
		}
		w := worker.New(env.Client, queue, worker.Options{})
		w.RegisterWorkflow(waitWorkflow)
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
		if err := wantResult(ctx, run, want); err != nil {
			return err
		}
		for range callbacks {
			select {
			case err := <-delivered:
				if err != nil {
					return err
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if retry {
			var due time.Time
			if err := eventually(ctx, 20*time.Second, func() error {
				var err error
				due, err = inspectStatuses(ctx, id, run, server.URL+path, siblingURL, false)
				return err
			}); err != nil {
				return err
			}
			fmt.Printf("%s stored callback backoff for run %s due %s\n", original, start.RunId, due)
			local := name == "callback_timer"
			if local {
				if err := inspectCallbackTimer(ctx, run, due); err != nil {
					return err
				}
			} else if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
			if time.Now().After(due) || attempts.Load() != 1 || (multi && successes.Load() != 1) {
				return fmt.Errorf("callback retried before the backoff inspection finished")
			}
			select {
			case err := <-delivered:
				if err != nil {
					return err
				}
				if time.Now().Before(due) {
					return fmt.Errorf("callback retried before the logical deadline %s", due)
				}
			case <-time.After(time.Until(due) + 15*time.Second):
				return fmt.Errorf("callback retry missing after %s on %s", due, original)
			case <-ctx.Done():
				return ctx.Err()
			}
			if local {
				if err := eventually(ctx, 10*time.Second, func() error {
					_, err := inspectStatuses(ctx, id, run, server.URL+path, siblingURL, true)
					return err
				}); err != nil {
					return err
				}
				fmt.Printf("%s persisted callback retry success before takeover\n", original)
				if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
					return err
				}
			}
		}
		if err := eventually(ctx, 30*time.Second, func() error {
			d, err := env.Client.DescribeWorkflowExecution(ctx, workflowID, start.RunId)
			if err != nil {
				return err
			}
			if len(d.Callbacks) != len(callbacks) {
				return fmt.Errorf("unexpected callback count %d", len(d.Callbacks))
			}
			for _, cb := range d.Callbacks {
				if cb.State != enumspb.CALLBACK_STATE_SUCCEEDED {
					return fmt.Errorf("callback has not reached succeeded state")
				}
			}
			return nil
		}); err != nil {
			return err
		}
		fmt.Printf("Verified Nexus callback for %s with expected result and persisted success\n", start.RunId)
		if err := env.Cluster.SwapHistory(ctx, original); err != nil {
			return err
		}
		closed, err := inspectNodes(ctx, id, run, len(callbacks))
		if err != nil {
			return err
		}
		if closed.next != after+3 || closed.nodeBytes == guarded.nodeBytes || closed.epoch <= guarded.epoch {
			return fmt.Errorf("missing persisted callback transition for %s", start.RunId)
		}
		if err := rereadSignal(ctx, env.Namespace, id, run, original, closed, want, signalID, idle); err != nil {
			return err
		}
		if retry {
			if _, err := inspectStatuses(ctx, id, run, server.URL+path, siblingURL, true); err != nil {
				return err
			}
		}
		select {
		case <-delivered:
			return fmt.Errorf("duplicate callback after takeover")
		case <-time.After(3 * time.Second):
			if (!retry && attempts.Load() != 1) || (retry && attempts.Load() != 2) || (multi && successes.Load() != 1) {
				return fmt.Errorf("unexpected independent delivery counts %d/%d", attempts.Load(), successes.Load())
			}
			fmt.Printf("run %s delivery counts primary=%d sibling=%d\n", start.RunId, attempts.Load(), successes.Load())
			return nil
		}
	}}
}
