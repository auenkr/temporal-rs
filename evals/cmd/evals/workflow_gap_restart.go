package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The isolated runner routes writes and the first public poll to child 1.
// Subsequent polls go to the root to receive the forwarded head of the FIFO.
func gapRestart(ctx context.Context, c *cluster.Cluster, ns, owner, next string, goAPI, rustAPI wf.WorkflowServiceClient) error {
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	q := smokeStartRequest(ns).TaskQueue
	q.Name = "gap-restart-" + q.Name
	child := "/_sys/" + q.Name + "/1"
	apis := []wf.WorkflowServiceClient{goAPI, rustAPI}
	kind, scheduled := enums.TASK_QUEUE_TYPE_WORKFLOW, int64(2)
	activity := os.Getenv("EVALS_ACTIVITY_GAP") == "true"
	if activity {
		kind, scheduled = enums.TASK_QUEUE_TYPE_ACTIVITY, 5
	}
	var workflowQueues [3]*tq.TaskQueue
	var runs [3]*common.WorkflowExecution
	var ids [3]int64
	enqueue := func(i int, impl string, count int64, pollers map[string]bool) error {
		r := smokeStartRequest(ns)
		if activity {
			workflowQueues[i] = r.TaskQueue
		} else {
			r.TaskQueue = q
		}
		r.WorkflowTaskTimeout = durationpb.New(2 * time.Minute)
		r.WorkflowExecutionTimeout = durationpb.New(4 * time.Minute)
		res, err := goAPI.StartWorkflowExecution(ctx, r)
		if err != nil {
			return err
		}
		runs[i] = &common.WorkflowExecution{WorkflowId: r.WorkflowId, RunId: res.RunId}
		if activity {
			if err := gapWorkflowTask(ctx, apis[i%2], ns, workflowQueues[i], runs[i], q); err != nil {
				return err
			}
		}
		if _, err := awaitMultipart(ctx, ns, impl, q.Name, apis, kind, count, pollers, false); err != nil {
			return err
		}
		var data []byte
		if err := db.QueryRow(ctx, `SELECT task_id,data FROM tasks WHERE position(convert_to($1::text,'UTF8') IN task_queue_id)>0 ORDER BY task_id DESC LIMIT 1`, child).Scan(&ids[i], &data); err != nil {
			return err
		}
		var task pb.AllocatedTaskInfo
		if err := proto.Unmarshal(data, &task); err != nil || task.GetData().GetRunId() != res.RunId || task.GetData().GetScheduledEventId() != scheduled || task.GetData().GetWorkflowId() != r.WorkflowId || task.GetTaskId() != ids[i] || ids[i] <= 0 || i == 1 && ids[1] <= ids[0] {
			return fmt.Errorf("unexpected stored task ids=%v run=%s: %v", ids, task.GetData().GetRunId(), err)
		}
		return nil
	}
	for i := range 2 {
		if err := enqueue(i, owner, int64(i+1), map[string]bool{}); err != nil {
			return err
		}
	}
	var lease, ack int64
	durable := func(stage string, gap bool) error {
		var data []byte
		var rows, current int64
		if err := db.QueryRow(ctx, `SELECT range_id,data,(SELECT count(*) FROM tasks t WHERE t.task_queue_id=q.task_queue_id) FROM task_queues q WHERE substring(task_queue_id FROM 17)=$1::bytea`, append([]byte(child), byte(kind))).Scan(&current, &data, &rows); err != nil {
			return err
		}
		var info pb.TaskQueueInfo
		if err := proto.Unmarshal(data, &info); err != nil {
			return err
		}
		fmt.Printf("Gap durable %s to %s stage=%s ids=%v lease=%d ack=%d count=%d rows=%d\n", owner, next, stage, ids, current, info.AckLevel, info.ApproximateBacklogCount, rows)
		if info.TaskType != kind || len(info.Subqueues) == 0 || info.Subqueues[0].AckLevel != info.AckLevel || info.AckLevel < ack || current < lease || stage == "reloaded" && current <= lease || gap && (info.AckLevel >= ids[0] || rows != 2) {
			return fmt.Errorf("unexpected child checkpoint at %s", stage)
		}
		if stage == "flushed" && (current != lease || info.AckLevel < ids[1] || info.ApproximateBacklogCount != 0 || info.Subqueues[0].ApproximateBacklogCount != 0) {
			return fmt.Errorf("final durable checkpoint does not cover both tasks")
		}
		switch stage {
		case "empty":
			if current <= lease || rows != 0 || info.ApproximateBacklogCount != 0 {
				return fmt.Errorf("stale queue after reacquisition")
			}
		case "fresh":
			if current != lease || rows != 1 || ids[2] <= info.AckLevel {
				return fmt.Errorf("expected one fresh task beyond durable ack")
			}
		case "final":
			if current != lease || rows != 0 || info.AckLevel < ids[2] || info.ApproximateBacklogCount != 0 || info.Subqueues[0].ApproximateBacklogCount != 0 {
				return fmt.Errorf("fresh task not durably drained")
			}
		}
		lease, ack = current, info.AckLevel
		return nil
	}
	poll := func(index int, identity string) ([]byte, error) {
		limit, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if activity {
			t, err := goAPI.PollActivityTaskQueue(limit, &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: identity})
			if err != nil || !proto.Equal(t.GetWorkflowExecution(), runs[index]) || t.GetAttempt() != 1 || t.GetActivityId() != "probe" || t.GetActivityType().GetName() != "gap" || len(t.GetTaskToken()) == 0 {
				return nil, fmt.Errorf("activity %d expected %v got %v attempt=%d: %v", ids[index], runs[index], t.GetWorkflowExecution(), t.GetAttempt(), err)
			}
			return t.TaskToken, nil
		}
		t, err := goAPI.PollWorkflowTaskQueue(limit, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: identity})
		if err != nil || !proto.Equal(t.GetWorkflowExecution(), runs[index]) || t.GetAttempt() != 1 || t.GetStartedEventId() != 3 || len(t.GetTaskToken()) == 0 {
			return nil, fmt.Errorf("expected task %d for %v got %v: %v", ids[index], runs[index], t.GetWorkflowExecution(), err)
		}
		return t.TaskToken, nil
	}
	later, err := poll(1, "local")
	if err != nil {
		return err
	}
	for _, stage := range []string{"before", "reloaded"} {
		impl, identities := owner, map[string]bool{"local": true}
		if stage == "reloaded" {
			impl, identities = next, map[string]bool{}
			if err := c.SwapMatching(ctx, next); err != nil {
				return err
			}
			for _, api := range apis {
				if err := waitForQueuePeer(ctx, ns, api); err != nil {
					return err
				}
			}
		}
		hints, err := awaitMultipart(ctx, ns, impl, q.Name, apis, kind, 2, identities, false)
		if err != nil || hints != [2]int64{0, 2} {
			return fmt.Errorf("%s gap hints=%v: %v", stage, hints, err)
		}
		if err := durable(stage, true); err != nil {
			return err
		}
	}
	head, err := poll(0, "root")
	if err != nil {
		return err
	}
	if err := durable("head", false); err != nil {
		return err
	}
	// Give a reloaded copy of the later task a poller while its token is live.
	emptyPoll := func(timeout time.Duration) error {
		limit, cancel := context.WithTimeout(ctx, timeout)
		if activity {
			defer cancel()
			dup, err := goAPI.PollActivityTaskQueue(limit, &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: "root"})
			if err != nil && status.Code(err) != codes.DeadlineExceeded || len(dup.GetTaskToken()) != 0 || dup.GetWorkflowExecution() != nil {
				return fmt.Errorf("duplicate activity execution=%v err=%v", dup.GetWorkflowExecution(), err)
			}
			return nil
		}
		dup, err := goAPI.PollWorkflowTaskQueue(limit, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: "root"})
		cancel()
		if err != nil && status.Code(err) != codes.DeadlineExceeded || len(dup.GetTaskToken()) != 0 || dup.GetWorkflowExecution() != nil {
			return fmt.Errorf("duplicate poll execution=%v err=%v", dup.GetWorkflowExecution(), err)
		}
		return nil
	}
	if err := emptyPoll(8 * time.Second); err != nil {
		return err
	}
	if _, err := awaitMultipart(ctx, ns, next, q.Name, apis, kind, 0, map[string]bool{"root": true}, false); err != nil {
		return err
	}
	if err := durable("drained", false); err != nil {
		return err
	}
	complete := func(i int, token []byte) error {
		if activity {
			if _, err := apis[i%2].RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: token}); err != nil {
				return err
			}
			return gapWorkflowTask(ctx, apis[1-i%2], ns, workflowQueues[i], runs[i], nil)
		}
		command := &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}
		if _, err := apis[i%2].RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: token, Commands: []*cmd.Command{command}}); err != nil {
			return err
		}
		return nil
	}
	checkHistory := func(i int) error {
		if activity {
			return verifyDrainedHistory(ctx, ns, runs[i], apis)
		}
		var first *wf.GetWorkflowExecutionHistoryResponse
		for _, api := range apis {
			res, err := api.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: runs[i]})
			events := res.GetHistory().GetEvents()
			if err != nil || len(events) != 5 || len(res.NextPageToken) != 0 || first != nil && !proto.Equal(first.History, res.History) {
				return fmt.Errorf("history mismatch for %v: %v", runs[i], err)
			}
			for j, typ := range []enums.EventType{enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED} {
				if events[j].EventId != int64(j+1) || events[j].EventType != typ {
					return fmt.Errorf("unexpected event %v", events[j])
				}
			}
			first = res
		}
		return nil
	}
	for i, token := range [][]byte{head, later} {
		if err := complete(i, token); err != nil {
			return err
		}
		if err := checkHistory(i); err != nil {
			return err
		}
	}
	// Read after graceful exit, before another process can acquire the lease.
	replace := func(stage, impl string) error {
		pid := c.PIDs()["matching"]
		if err := c.StopService("matching"); err != nil {
			return err
		}
		if err := durable(stage, false); err != nil {
			return err
		}
		if err := c.StartMatchingReplacement(ctx, impl, pid); err != nil {
			return err
		}
		for _, api := range apis {
			if err := waitForQueuePeer(ctx, ns, api); err != nil {
				return err
			}
		}
		return nil
	}
	if err := replace("flushed", owner); err != nil {
		return err
	}
	if _, err := awaitMultipart(ctx, ns, owner, q.Name, apis, kind, 0, map[string]bool{}, false); err != nil {
		return err
	}
	if err := durable("empty", false); err != nil {
		return err
	}
	// Let the reader age beyond the default deletion interval while checking
	// for old work. No worker is waiting when the fresh write is submitted.
	if err := emptyPoll(17 * time.Second); err != nil {
		return err
	}
	if err := enqueue(2, owner, 1, map[string]bool{"root": true}); err != nil {
		return err
	}
	if err := durable("fresh", false); err != nil {
		return err
	}
	fresh, err := poll(2, "root")
	if err != nil {
		return err
	}
	if err := complete(2, fresh); err != nil {
		return err
	}
	if err := emptyPoll(8 * time.Second); err != nil {
		return err
	}
	if _, err := awaitMultipart(ctx, ns, owner, q.Name, apis, kind, 0, map[string]bool{"root": true}, false); err != nil {
		return err
	}
	for i := range runs {
		if err := checkHistory(i); err != nil {
			return err
		}
	}
	if err := replace("final", next); err != nil {
		return err
	}
	fmt.Printf("Gap verified %s to %s back to %s type=%d ids=%v\n", owner, next, owner, kind, ids)
	return nil
}

// Workflow tasks use separate private queues with ordinary routing. Only the
// scheduled activity participates in the child partition handoff.
func gapWorkflowTask(ctx context.Context, api wf.WorkflowServiceClient, ns string, queue *tq.TaskQueue, run *common.WorkflowExecution, activityQueue *tq.TaskQueue) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	started := int64(9)
	command := &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}
	if activityQueue != nil {
		started = 3
		a := &cmd.ScheduleActivityTaskCommandAttributes{ActivityId: "probe", ActivityType: &common.ActivityType{Name: "gap"}, TaskQueue: activityQueue, StartToCloseTimeout: durationpb.New(3 * time.Minute)}
		command = &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}
	}
	task, err := api.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: "gap-workflow"})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || task.GetStartedEventId() != started || task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("expected workflow %v event %d got %v event %d attempt %d: %v", run, started, task.GetWorkflowExecution(), task.GetStartedEventId(), task.GetAttempt(), err)
	}
	_, err = api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: task.TaskToken, Commands: []*cmd.Command{command}})
	return err
}
