package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	queuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func heartbeatReplacement(ctx context.Context, env *Env, logPath, reason, support string) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	api := env.Client.WorkflowService()
	desc, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	id := uuid.NewString()
	probe := resetWorkflow{env: env, id: id, queue: id}
	timeout := time.Minute
	if reason == "timeout" {
		timeout = 15 * time.Second
	}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: timeout}, waitWorkflow)
	if err != nil {
		return err
	}
	prefix := "temporal-sys/worker-commands/" + env.Namespace + "/"
	oldWorker, newWorker := uuid.NewString(), uuid.NewString()
	oldQueue, newQueue := prefix+oldWorker, prefix+newWorker
	poll := func(worker, mode string, attempt int32, started int64) (*ws.PollWorkflowTaskQueueResponse, error) {
		req := &ws.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace, Identity: worker, WorkerInstanceKey: worker, WorkerControlTaskQueue: prefix + worker,
			TaskQueue: &queuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		}
		if mode != "absent" {
			req.Capabilities = &ws.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowHeartbeatNotification: mode == "true"}
		}
		task, err := api.PollWorkflowTaskQueue(ctx, req)
		if err != nil || task.GetWorkflowExecution().GetRunId() != run.GetRunID() || task.GetAttempt() != attempt || task.GetStartedEventId() != started || len(task.GetTaskToken()) == 0 {
			return nil, fmt.Errorf("poll got attempt=%d started=%d: %v", task.GetAttempt(), task.GetStartedEventId(), err)
		}
		return task, nil
	}
	first, err := poll(oldWorker, "true", 1, 3)
	if err != nil {
		return err
	}
	initial, err := readRepair(ctx, ns, run)
	if err != nil || initial.info.WorkflowTaskWorkerControlQueue != oldQueue || initial.info.WorkflowTaskRequestId == "" {
		return fmt.Errorf("missing initial owner: %v", err)
	}
	cause := enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE
	if reason == "failure" {
		_, err = api.RespondWorkflowTaskFailed(ctx, &ws.RespondWorkflowTaskFailedRequest{Namespace: env.Namespace, Identity: oldWorker, TaskToken: first.TaskToken, Cause: cause})
		if err != nil {
			return err
		}
	}
	retry, err := poll(newWorker, support, 2, 6)
	if err != nil || bytes.Equal(first.TaskToken, retry.GetTaskToken()) {
		return fmt.Errorf("expected distinct retry token: %v", err)
	}
	wantQueue, sends := "", 0
	if support == "true" {
		wantQueue, sends = newQueue, 1
	}
	before, err := readRepair(ctx, ns, run)
	if err != nil {
		return err
	}
	info := before.info
	if info.WorkflowTaskAttempt != 2 || info.WorkflowTaskScheduledEventId != 5 || info.WorkflowTaskStartedEventId != 6 || info.WorkflowTaskWorkerControlQueue != wantQueue || info.WorkflowTaskRequestId == "" || info.WorkflowTaskRequestId == initial.info.WorkflowTaskRequestId {
		return fmt.Errorf("wrong persisted retry owner or task identity")
	}
	complete := func(worker string, token []byte) error {
		_, err := api.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{Namespace: env.Namespace, Identity: worker, TaskToken: token})
		return err
	}
	if err := complete(oldWorker, first.TaskToken); err == nil || serviceerror.ToStatus(err).Code() != codes.NotFound {
		return fmt.Errorf("expected stale completion NotFound: %v", err)
	}
	after, err := readRepair(ctx, ns, run)
	if err != nil || before.version != after.version || before.next != after.next || !proto.Equal(info, after.info) {
		return fmt.Errorf("stale completion mutated retry: %v", err)
	}
	oldNotice, newNotice := make(chan error, 1), make(chan error, 1)
	go func() { oldNotice <- receiveHeartbeat(ctx, api, env.Namespace, oldQueue, first) }()
	go func() { newNotice <- receiveHeartbeat(ctx, api, env.Namespace, newQueue, retry) }()
	if err := eventually(ctx, 5*time.Second, func() error {
		log, err := os.ReadFile(logPath)
		if err != nil || !bytes.Contains(log, []byte("WHN_POLL "+oldQueue+"\n")) || !bytes.Contains(log, []byte("WHN_POLL "+newQueue+"\n")) {
			return fmt.Errorf("missing replacement control polls: %v", err)
		}
		if bytes.Contains(log, []byte("WHN_SEND "+oldQueue+" ")) || bytes.Contains(log, []byte("WHN_SEND "+newQueue+" ")) {
			return fmt.Errorf("premature dispatch")
		}
		return nil
	}); err != nil {
		return err
	}
	if err := probe.signal(ctx, run.GetRunID(), "first"); err != nil {
		return err
	}
	if sends == 1 {
		select {
		case err := <-newNotice:
			if err != nil {
				return err
			}
		case <-time.After(5 * time.Second):
			return fmt.Errorf("missing retry notification")
		}
	}
	if err := probe.signal(ctx, run.GetRunID(), "second"); err != nil {
		return err
	}
	select {
	case err := <-oldNotice:
		return fmt.Errorf("old worker poll returned: %v", err)
	case err := <-newNotice:
		return fmt.Errorf("unexpected replacement poll result: %v", err)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2500 * time.Millisecond):
	}
	if err := complete(newWorker, retry.TaskToken); err != nil {
		return err
	}
	if err := probe.completeTask(ctx, run.GetRunID(), true); err != nil {
		return err
	}
	events, err := probe.history(ctx, run.GetRunID())
	if err != nil || len(events) != 13 {
		return fmt.Errorf("retry history length=%d: %v", len(events), err)
	}
	if reason == "failure" {
		failed := events[3].GetWorkflowTaskFailedEventAttributes()
		if failed.GetCause() != cause || failed.GetScheduledEventId() != 2 || failed.GetStartedEventId() != 3 {
			return fmt.Errorf("wrong failure linkage")
		}
	} else {
		expired := events[3].GetWorkflowTaskTimedOutEventAttributes()
		if expired.GetTimeoutType() != enumspb.TIMEOUT_TYPE_START_TO_CLOSE || expired.GetScheduledEventId() != 2 || expired.GetStartedEventId() != 3 {
			return fmt.Errorf("wrong timeout linkage")
		}
	}
	if events[5].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 5 || events[6].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 6 || events[7].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "first" || events[8].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "second" || events[12].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 12 {
		return fmt.Errorf("wrong retry or signal linkage")
	}
	log, err := os.ReadFile(logPath)
	if err != nil || bytes.Contains(log, []byte("WHN_SEND "+oldQueue+" ")) || bytes.Count(log, []byte("WHN_SEND "+newQueue+" ")) != sends {
		return fmt.Errorf("unexpected old or replacement dispatch count: %v", err)
	}
	rows, err := chainSQL(ctx, id, `SELECT count(*) FROM eval_whn_outbound WHERE position(convert_to(:'wid','UTF8') IN data)>0;`)
	if err != nil || rows != "0" {
		return fmt.Errorf("unexpected outbound rows=%s: %v", rows, err)
	}
	fmt.Printf("retry=%s support=%s stale=NotFound old=0 new=%d signals=2 outbound=0\n", reason, support, sends)
	return nil
}
