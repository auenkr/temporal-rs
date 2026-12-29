package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	update "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	"google.golang.org/protobuf/proto"
)

func reappliedCallbackWorkflow(ctx workflow.Context) error {
	count := 0
	if err := workflow.SetUpdateHandler(ctx, "pending", func(ctx workflow.Context) (string, error) {
		count++
		return fmt.Sprintf("%s/%d", workflow.GetInfo(ctx).WorkflowExecution.RunID, count), nil
	}); err != nil {
		return err
	}
	return workflow.Await(ctx, func() bool { return count > 1 })
}

func deliverReappliedCallbacks(ctx context.Context, active *restoreCluster, db *workerCluster, start *wf.StartWorkflowExecutionRequest, run string, closed bool, req *update.Request, attachments []*remoteAttachment, duplicate func() error) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	const address = "127.0.0.1:18988"
	type target struct{ request, probe, path string }
	want := map[string]target{}
	for _, a := range attachments {
		for i, cb := range a.AttachedCompletionCallbacks {
			n := cb.GetNexus()
			route := strings.TrimPrefix(n.Url, "http://"+address)
			path := fmt.Sprintf("Updates$%s$Callbacks#%s-%d", a.UpdateId, a.AttachedRequestId, i)
			want[route] = target{a.AttachedRequestId, n.Header["X-Probe"], path}
		}
	}
	if len(want) != 4 {
		return fmt.Errorf("expected four distinct callback routes")
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var invalid error
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var result string
		err := json.NewDecoder(r.Body).Decode(&result)
		route := r.URL.Path
		t, ok := want[route]
		link := r.Header.Get("Nexus-Link")
		mu.Lock()
		defer mu.Unlock()
		seen[route]++
		if !ok || seen[route] != 1 || err != nil || result != run+"/1" || r.Method != http.MethodPost || r.Header.Get("X-Probe") != t.probe || r.Header.Get("Nexus-Operation-State") != "succeeded" || !strings.Contains(link, t.request) || !strings.Contains(link, run) {
			invalid = fmt.Errorf("unexpected callback route=%s seen=%v result=%q link=%q: %v", route, seen, result, link, err)
		}
		fmt.Printf("reapplied HTTP run=%s route=%s request=%s result=%s count=%d\n", run, route, t.request, result, seen[route])
		w.WriteHeader(http.StatusOK)
	}))
	server.Listener.Close()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	server.Listener = listener
	server.Start()
	defer server.Close()
	c, err := client.Dial(client.Options{HostPort: active.address, Namespace: start.Namespace})
	if err != nil {
		return err
	}
	defer c.Close()
	opts := workflow.RegisterOptions{Name: start.WorkflowType.Name}
	w := worker.New(c, start.TaskQueue.Name, worker.Options{DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(reappliedCallbackWorkflow, opts)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	key := uuid.MustParse(run)
	execution := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: run}
	var terminal map[string][]byte
	if err := awaitRestoreFor(ctx, 35*time.Second, "reapplied callbacks succeeded", func(ctx context.Context) error {
		nodes, err := reapplyCallbackNodes(ctx, db, key)
		if err != nil {
			return err
		}
		for _, t := range want {
			var state callbackpb.CallbackState
			if err := proto.Unmarshal(nodes[t.path], &state); err != nil {
				return err
			}
			if state.RequestId != t.request || state.Status != callbackpb.CALLBACK_STATUS_SUCCEEDED || state.Attempt != 1 || state.LastAttemptCompleteTime == nil || state.NextAttemptScheduleTime != nil || state.LastAttemptFailure != nil {
				return fmt.Errorf("callback path=%s state=%v", t.path, &state)
			}
		}
		terminal = nodes
		return nil
	}); err != nil {
		rows, sqlErr := db.sql(ctx, "SELECT encode(data,'hex') FROM history_immediate_tasks WHERE category_id=7")
		fmt.Printf("delivery diagnostic outbound query err=%v\n", sqlErr)
		for _, raw := range strings.Fields(rows) {
			data, _ := hex.DecodeString(raw)
			var task persistence.OutboundTaskInfo
			if proto.Unmarshal(data, &task) == nil && task.RunId == run {
				fmt.Printf("delivery diagnostic outbound %v\n", &task)
			}
		}
		h, readErr := fullLocalHistory(ctx, active.workflow, start.Namespace, execution)
		return fmt.Errorf("delivery %w history=%v read=%v", err, h, readErr)
	}
	before, err := fullLocalHistory(ctx, active.workflow, start.Namespace, execution)
	const end = 12
	if err != nil || int64(len(before.GetEvents())) != end {
		return fmt.Errorf("completion history %v: %v", before, err)
	}
	// A warm direct admission is absent from the already-created update
	// registry. Check the exact failure and recovery separately from a fork.
	admission := int64(5)
	if !closed {
		admission = 3
		failed := before.Events[6].GetWorkflowTaskFailedEventAttributes()
		msg := failed.GetFailure().GetMessage()
		if failed.GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE || failed.GetScheduledEventId() != 2 || failed.GetStartedEventId() != 6 || !strings.Contains(msg, req.Meta.UpdateId) || !strings.Contains(msg, "state Completed") || before.Events[7].GetWorkflowTaskScheduledEventAttributes().GetAttempt() != 2 {
			return fmt.Errorf("unexpected running update retry %v", before)
		}
		fmt.Printf("warm admission task retry run=%s cause=%s\n", run, failed.GetCause())
	}
	if before.Events[9].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 9 {
		return fmt.Errorf("unexpected completion task %v", before.Events[9])
	}
	a := before.Events[end-2].GetWorkflowExecutionUpdateAcceptedEventAttributes()
	done := before.Events[end-1].GetWorkflowExecutionUpdateCompletedEventAttributes()
	payloads, err := converter.GetDefaultDataConverter().ToPayloads(run + "/1")
	if err != nil || a.GetProtocolInstanceId() != req.Meta.UpdateId || a.GetAcceptedRequestSequencingEventId() != admission || done.GetAcceptedEventId() != end-1 || done.GetMeta().GetUpdateId() != req.Meta.UpdateId || !proto.Equal(done.GetOutcome().GetSuccess(), payloads) {
		return fmt.Errorf("invalid acceptance=%v completion=%v: %v", a, done, err)
	}
	snapshot := func() (string, error) {
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=%d AND c.status=1`, key[:], end+1))
		if err != nil {
			return "", err
		}
		version, raw, ok := strings.Cut(row, "|")
		data, err := hex.DecodeString(raw)
		var info persistence.WorkflowExecutionInfo
		if !ok || err != nil || proto.Unmarshal(data, &info) != nil || len(info.UpdateInfos) != 1 || info.WorkflowTaskScheduledEventId != 0 {
			return "", fmt.Errorf("invalid completion SQL for %s", run)
		}
		ptr := info.UpdateInfos[req.Meta.UpdateId].GetCompletion()
		if ptr.GetEventId() != end || ptr.GetEventBatchId() != end-2 {
			return "", fmt.Errorf("completion pointer %v", ptr)
		}
		fmt.Printf("delivered update SQL run=%s version=%s event=%d\n", run, version, end)
		return row, nil
	}
	row, err := snapshot()
	if err != nil {
		return err
	}
	if err := duplicate(); err != nil {
		return err
	}
	resp, err := active.workflow.UpdateWorkflowExecution(ctx, &wf.UpdateWorkflowExecutionRequest{
		Namespace: start.Namespace, WorkflowExecution: execution, Request: req,
		WaitPolicy: &update.WaitPolicy{LifecycleStage: enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED},
	})
	if err != nil || resp.GetStage() != enums.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED || !proto.Equal(resp.GetOutcome(), done.Outcome) || !proto.Equal(resp.GetUpdateRef().GetWorkflowExecution(), execution) || resp.GetUpdateRef().GetUpdateId() != req.Meta.UpdateId {
		return fmt.Errorf("completed retry %v: %v", resp, err)
	}
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflowWithOptions(reappliedCallbackWorkflow, opts)
	if err := replay.ReplayWorkflowHistory(nil, before); err != nil {
		return err
	}
	time.Sleep(2 * time.Second)
	if after, err := fullLocalHistory(ctx, active.workflow, start.Namespace, execution); err != nil || !proto.Equal(before, after) {
		return fmt.Errorf("duplicate changed history %v: %v", after, err)
	}
	if current, err := snapshot(); err != nil || current != row {
		return fmt.Errorf("duplicate changed completion SQL: %v", err)
	}
	if nodes, err := reapplyCallbackNodes(ctx, db, key); err != nil || !maps.EqualFunc(nodes, terminal, bytes.Equal) {
		return fmt.Errorf("duplicate changed callback nodes: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if invalid != nil || len(seen) != len(want) {
		return fmt.Errorf("callback receipts %v: %v", seen, invalid)
	}
	fmt.Printf("reapplied delivery verified closed=%t run=%s receipts=%d\n", closed, run, len(seen))
	return nil
}
