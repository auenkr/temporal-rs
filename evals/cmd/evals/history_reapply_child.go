package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func resetChildRedirect(ctx context.Context, active *restoreCluster, db *workerCluster, name, ns string) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	parent, child := smokeStartRequest(name), smokeStartRequest(name)
	deleted := os.Getenv("REAPPLY_CHILD_RETENTION") == "true"
	if deleted {
		parent.WorkflowExecutionTimeout = durationpb.New(5 * time.Minute)
		child.WorkflowExecutionTimeout = durationpb.New(5 * time.Minute)
	}
	c := active.workflow
	start, err := c.StartWorkflowExecution(ctx, parent)
	if err != nil {
		return err
	}
	base := &common.WorkflowExecution{WorkflowId: parent.WorkflowId, RunId: start.RunId}
	task := func(req *wf.StartWorkflowExecutionRequest, run *common.WorkflowExecution, started int64, commands ...*command.Command) error {
		poll, err := c.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity})
		if err != nil || !proto.Equal(poll.GetWorkflowExecution(), run) || poll.GetStartedEventId() != started {
			return fmt.Errorf("task expected %d got %v: %v", started, poll, err)
		}
		_, err = c.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: poll.TaskToken, Identity: req.Identity, Commands: commands})
		return err
	}
	attrs := &command.StartChildWorkflowExecutionCommandAttributes{
		Namespace: name, WorkflowId: child.WorkflowId, WorkflowType: child.WorkflowType, TaskQueue: child.TaskQueue,
		ParentClosePolicy: enums.PARENT_CLOSE_POLICY_TERMINATE, WorkflowExecutionTimeout: child.WorkflowExecutionTimeout, WorkflowTaskTimeout: child.WorkflowTaskTimeout,
	}
	spawn := &command.Command{CommandType: enums.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
		Attributes: &command.Command_StartChildWorkflowExecutionCommandAttributes{StartChildWorkflowExecutionCommandAttributes: attrs}}
	if err := task(parent, base, 3, spawn); err != nil {
		return err
	}
	if err := task(parent, base, 8); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, c, name, base)
	if err != nil || len(h.GetEvents()) != 9 || h.Events[8].GetWorkflowTaskCompletedEventAttributes() == nil {
		return fmt.Errorf("parent checkpoint %v: %v", h, err)
	}
	execution := h.Events[5].GetChildWorkflowExecutionStartedEventAttributes().GetWorkflowExecution()
	if execution.GetWorkflowId() != child.WorkflowId || execution.GetRunId() == "" {
		return fmt.Errorf("started child %v", execution)
	}
	current := base
	for hop := 1; hop <= 2; hop++ {
		resp, err := c.ResetWorkflowExecution(ctx, &wf.ResetWorkflowExecutionRequest{Namespace: name, WorkflowExecution: current, WorkflowTaskFinishEventId: 9, RequestId: uuid.NewString(), Reason: "pending child"})
		if err != nil {
			return fmt.Errorf("reset hop %d: %w", hop, err)
		}
		next := &common.WorkflowExecution{WorkflowId: parent.WorkflowId, RunId: resp.RunId}
		fork, err := fullLocalHistory(ctx, c, name, next)
		if err != nil || len(fork.GetEvents()) != 10 || fork.Events[8].GetWorkflowTaskFailedEventAttributes().GetBaseRunId() != current.RunId || fork.Events[8].GetWorkflowTaskFailedEventAttributes().GetNewRunId() != next.RunId || fork.Events[9].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("reset hop %d history %v: %v", hop, fork, err)
		}
		id := uuid.MustParse(current.RunId)
		raw, err := db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex')", id[:]))
		data, decode := hex.DecodeString(raw)
		var info persistence.WorkflowExecutionInfo
		if err != nil || decode != nil || proto.Unmarshal(data, &info) != nil || info.ResetRunId != next.RunId || !info.WorkflowWasReset {
			return fmt.Errorf("reset link %s -> %s got %s: %v", current.RunId, next.RunId, info.ResetRunId, err)
		}
		id = uuid.MustParse(next.RunId)
		raw, err = db.sql(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM child_execution_info_maps WHERE run_id=decode('%x','hex') AND initiated_id=5", id[:]))
		data, decode = hex.DecodeString(raw)
		var pending persistence.ChildExecutionInfo
		if err != nil || decode != nil || proto.Unmarshal(data, &pending) != nil || pending.StartedRunId != execution.RunId || pending.StartedEventId != 6 {
			return fmt.Errorf("redirect pending %v: %v", &pending, err)
		}
		fmt.Printf("child reset hop=%d parent=%s successor=%s child=%s\n", hop, current.RunId, next.RunId, execution.RunId)
		current = next
	}
	want := "Pending child execution not found."
	if deleted {
		if _, err := c.DeleteWorkflowExecution(ctx, &wf.DeleteWorkflowExecutionRequest{Namespace: name, WorkflowExecution: base}); err != nil {
			return err
		}
		key := uuid.MustParse(base.RunId)
		if err := awaitRestoreFor(ctx, 120*time.Second, "recorded parent deletion", func(ctx context.Context) error {
			count, err := db.sql(ctx, fmt.Sprintf("SELECT count(*) FROM executions WHERE run_id=decode('%x','hex')", key[:]))
			if err != nil || count != "0" {
				return fmt.Errorf("remaining parent rows=%s: %v", count, err)
			}
			return nil
		}); err != nil {
			return err
		}
		want = fmt.Sprintf("workflow execution not found for workflow ID %q and run ID %q", base.WorkflowId, base.RunId)
		fmt.Printf("removed recorded parent=%s current=%s\n", base.RunId, current.RunId)
	}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	notify := &historyservice.RecordChildExecutionCompletedRequest{NamespaceId: ns, ParentExecution: base, ParentInitiatedId: 5, ParentInitiatedVersion: h.Events[4].Version, ChildExecution: execution, ChildFirstExecutionRunId: uuid.NewString()}
	reject := func() error {
		_, err := historyservice.NewHistoryServiceClient(conn).RecordChildExecutionCompleted(ctx, notify)
		if status.Code(err) != codes.NotFound || status.Convert(err).Message() != want {
			return fmt.Errorf("redirect rejection: %v", err)
		}
		return nil
	}
	if err := reject(); err != nil {
		return err
	}
	if deleted {
		notify.ChildFirstExecutionRunId = ""
		if err := reject(); err != nil {
			return err
		}
		notify.ChildFirstExecutionRunId = execution.RunId
		notify.ParentInitiatedVersion++
		if err := reject(); err != nil {
			return err
		}
		notify.ParentInitiatedVersion--
	}
	result := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("after-two-resets")}}}
	if err := task(child, execution, 3, &command.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{Result: result}}}); err != nil {
		return err
	}
	closed, err := fullLocalHistory(ctx, c, name, execution)
	if err != nil || len(closed.GetEvents()) != 5 || !proto.Equal(closed.Events[0].GetWorkflowExecutionStartedEventAttributes().GetParentWorkflowExecution(), base) {
		return fmt.Errorf("child history %v: %v", closed, err)
	}
	if err := awaitRestoreFor(ctx, 25*time.Second, "real child delivery", func(ctx context.Context) error {
		got, err := fullLocalHistory(ctx, c, name, current)
		if err != nil || len(got.GetEvents()) != 11 {
			return fmt.Errorf("events=%d: %v", len(got.GetEvents()), err)
		}
		a := got.Events[10].GetChildWorkflowExecutionCompletedEventAttributes()
		if a.GetInitiatedEventId() != 5 || a.GetStartedEventId() != 6 || !proto.Equal(a.GetWorkflowExecution(), execution) || !proto.Equal(a.GetResult(), result) {
			return fmt.Errorf("child completion %v", a)
		}
		return nil
	}); err != nil {
		return err
	}
	id := uuid.MustParse(current.RunId)
	snapshot := func() (string, error) {
		return db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex') FROM executions e
JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=12 AND c.status=1
AND NOT EXISTS (SELECT 1 FROM child_execution_info_maps p WHERE p.run_id=e.run_id)`, id[:]))
	}
	before, err := snapshot()
	if err != nil || before == "" {
		return fmt.Errorf("missing current parent after delivery: %v", err)
	}
	notify.ChildFirstExecutionRunId, notify.CompletionEvent = execution.RunId, closed.Events[4]
	if err := reject(); err != nil {
		return err
	}
	if after, err := snapshot(); err != nil || before != after {
		return fmt.Errorf("duplicate changed parent: %v", err)
	}
	if deleted {
		if _, err := c.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: current, Reason: "reuse both IDs"}); err != nil {
			return err
		}
		if err := reject(); err != nil {
			return err
		}
		parent.RequestId = uuid.NewString()
		reused, err := c.StartWorkflowExecution(ctx, parent)
		if err != nil {
			return err
		}
		unrelated := &common.WorkflowExecution{WorkflowId: base.WorkflowId, RunId: reused.RunId}
		if err := task(parent, unrelated, 3, spawn); err != nil {
			return err
		}
		if err := task(parent, unrelated, 8); err != nil {
			return err
		}
		key := uuid.MustParse(reused.RunId)
		guard := func() (string, error) {
			return db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex'),encode(p.data,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
JOIN child_execution_info_maps p USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=10 AND c.status=1 AND p.initiated_id=5`, key[:]))
		}
		initial, err := guard()
		if err != nil || initial == "" {
			return fmt.Errorf("missing unrelated pending child: %v", err)
		}
		other, err := fullLocalHistory(ctx, c, name, unrelated)
		if err != nil || len(other.GetEvents()) != 9 {
			return fmt.Errorf("unrelated history %v: %v", other, err)
		}
		next := other.Events[5].GetChildWorkflowExecutionStartedEventAttributes().GetWorkflowExecution()
		if next.GetWorkflowId() != child.WorkflowId || next.GetRunId() == "" || next.GetRunId() == execution.RunId {
			return fmt.Errorf("expected distinct child %v", next)
		}
		if err := reject(); err != nil {
			return err
		}
		if final, err := guard(); err != nil || initial != final {
			return fmt.Errorf("old completion changed unrelated current: %v", err)
		}
		fmt.Printf("unrelated current protected parent=%s child=%s stale=%s\n", reused.RunId, next.RunId, execution.RunId)
	}
	fmt.Printf("child redirect verified original=%s current=%s child=%s\n", base.RunId, current.RunId, execution.RunId)
	return nil
}
