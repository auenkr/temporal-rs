package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/payloads"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The isolated runner routes writes and the first public poll to child 1.
// Subsequent polls go to the root to receive the forwarded head of the FIFO.
func gapRestart(ctx context.Context, c *cluster.Cluster, ns, owner, next string, goAPI, rustAPI wf.WorkflowServiceClient, swapHistory func(func() error) error) error {
	both := swapHistory != nil && os.Getenv("EVALS_GAP_BOTH") == "true"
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
	expiry := activity && os.Getenv("EVALS_ACTIVITY_GAP_EXPIRY") == "true"
	canceled := activity && os.Getenv("EVALS_ACTIVITY_GAP_CANCEL") == "true"
	startedCancel := activity && os.Getenv("EVALS_ACTIVITY_GAP_STARTED_CANCEL") == "true"
	if swapHistory != nil && !startedCancel {
		return fmt.Errorf("History handoff requires started cancellation")
	}
	if canceled && expiry || startedCancel && (expiry || canceled) {
		return fmt.Errorf("choose one activity gap outcome")
	}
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
			if err := gapWorkflowTask(ctx, apis[i%2], ns, workflowQueues[i], runs[i], q, 3, expiry && i == 0); err != nil {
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
	gapRows := int64(2)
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
		if both && stage == "history" {
			if current <= lease {
				return fmt.Errorf("replacement did not advance Matching lease %d", lease)
			}
		} else if swapHistory != nil && lease != 0 && current != lease {
			return fmt.Errorf("fixed Matching lease changed from %d to %d", lease, current)
		}
		if info.TaskType != kind || len(info.Subqueues) == 0 || info.Subqueues[0].AckLevel != info.AckLevel || info.AckLevel < ack || current < lease || stage == "reloaded" && current <= lease || gap && (info.AckLevel >= ids[0] || rows != gapRows) {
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
			// With a stable reader, acknowledged replay rows can remain until
			// the next deletion batch. The final checkpoint requires zero rows.
			pending := rows
			if swapHistory != nil {
				if err := db.QueryRow(ctx, `SELECT count(*) FROM tasks WHERE substring(task_queue_id FROM 17)=$1::bytea AND task_id>$2`, append([]byte(child), byte(kind)), info.AckLevel).Scan(&pending); err != nil {
					return err
				}
			}
			if current != lease || pending != 1 || ids[2] <= info.AckLevel {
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
	heartbeat := func(want bool) error {
		for i, api := range apis {
			res, err := api.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: ns, TaskToken: later, Identity: "local"})
			if err != nil || res.GetCancelRequested() != want || res.GetActivityPaused() || res.GetActivityReset() {
				return fmt.Errorf("frontend %d heartbeat want cancellation %t got %v: %v", i, want, res, err)
			}
		}
		return nil
	}
	for _, stage := range []string{"before", "reloaded"} {
		impl, identities := owner, map[string]bool{"local": true}
		if stage == "reloaded" {
			impl, identities = next, map[string]bool{}
			if canceled || startedCancel {
				index := 0
				if startedCancel {
					index = 1
					if err := heartbeat(false); err != nil {
						return err
					}
				}
				if err := requestGapCancel(ctx, ns, runs[index], workflowQueues[index], apis); err != nil {
					return err
				}
				if startedCancel {
					if err := heartbeat(true); err != nil {
						return err
					}
					if err := gapCancelHistory(ctx, ns, runs[1], apis, 10); err != nil {
						return err
					}
				} else if err := gapCancelHistory(ctx, ns, runs[0], apis, 12); err != nil {
					return err
				}
				if _, err := awaitMultipart(ctx, ns, owner, q.Name, apis, kind, 2, map[string]bool{"local": true}, false); err != nil {
					return err
				}
				if err := durable("canceled", true); err != nil {
					return err
				}
			}
			if swapHistory != nil {
				if err := swapHistory(func() error {
					if err := heartbeat(true); err != nil {
						return err
					}
					return gapCancelHistory(ctx, ns, runs[1], apis, 10)
				}); err != nil {
					return err
				}
				if !both {
					identities["local"] = true
				}
				stage = "history"
			} else if expiry {
				pid := c.PIDs()["matching"]
				if err := c.StopService("matching"); err != nil {
					return err
				}
				if err := gapExpiryHistory(ctx, ns, runs[0], apis, 5); err != nil {
					return err
				}
				if err := awaitRestoreFor(ctx, gapExpiryDelay+30*time.Second, "expiry without Matching", func(call context.Context) error {
					return gapExpiryHistory(call, ns, runs[0], apis, 7)
				}); err != nil {
					return err
				}
				if err := durable("expired", true); err != nil {
					return err
				}
				if err := c.StartMatchingReplacement(ctx, next, pid); err != nil {
					return err
				}
			} else if err := c.SwapMatching(ctx, next); err != nil {
				return err
			}
			for _, api := range apis {
				if err := waitForQueuePeer(ctx, ns, api); err != nil {
					return err
				}
			}
			if expiry || canceled {
				for i, api := range apis {
					s, err := readQueueSnapshot(ctx, api, ns, q.Name, kind)
					if err != nil || len(s.pollers) != 0 || s.hints[0] != 0 || s.hints[1] < 0 || s.hints[1] > 2 || canceled && !s.matches(2, map[string]bool{}) {
						return fmt.Errorf("gap reload snapshot %+v: %v", s, err)
					}
					fmt.Printf("Gap reload frontend=%d %+v\n", i, s)
				}
				break
			}
		}
		if stage == "history" {
			// A replacement may redispatch uncheckpointed transfer tasks.
			// Count physical copies separately from user-visible delivery.
			if err := awaitRestoreFor(ctx, 30*time.Second, "Gap transfer copies verified", func(call context.Context) error {
				rows, err := db.Query(call, `SELECT task_id,data FROM tasks WHERE substring(task_queue_id FROM 17)=$1::bytea ORDER BY task_id`, append([]byte(child), byte(kind)))
				if err != nil {
					return err
				}
				defer rows.Close()
				var copies [2]int64
				for rows.Next() {
					var id int64
					var data []byte
					if err := rows.Scan(&id, &data); err != nil {
						return err
					}
					var task pb.AllocatedTaskInfo
					if err := proto.Unmarshal(data, &task); err != nil {
						return err
					}
					i := 0
					if task.GetData().GetRunId() == runs[1].RunId {
						i = 1
					}
					if task.TaskId != id || task.GetData().GetRunId() != runs[i].RunId || task.GetData().GetWorkflowId() != runs[i].WorkflowId || task.GetData().GetScheduledEventId() != 5 || copies[i] == 0 && ids[i] != id {
						return fmt.Errorf("unexpected transfer %v", task.GetData())
					}
					copies[i]++
				}
				if err := rows.Err(); err != nil {
					return err
				}
				gapRows = copies[0] + copies[1]
				if copies[0] == 0 || copies[1] == 0 || copies[0] > 2 || copies[1] > 2 {
					return fmt.Errorf("unexpected transfer counts %v", copies)
				}
				for _, api := range apis {
					s, err := readQueueSnapshot(call, api, ns, q.Name, kind)
					if err != nil || !s.matches(gapRows, identities) {
						return fmt.Errorf("copies %v snapshot %+v: %v", copies, s, err)
					}
				}
				fmt.Printf("Gap physical copies %v\n", copies)
				return nil
			}); err != nil {
				return err
			}
		}
		hints, err := awaitMultipart(ctx, ns, impl, q.Name, apis, kind, gapRows, identities, false)
		if err != nil || hints != [2]int64{0, gapRows} {
			return fmt.Errorf("%s gap hints=%v: %v", stage, hints, err)
		}
		if err := durable(stage, true); err != nil {
			return err
		}
	}
	rootPollers := map[string]bool{"root": true}
	if swapHistory != nil && !both {
		rootPollers["local"] = true
	}
	var head []byte
	if startedCancel {
		if err := heartbeat(true); err != nil {
			return err
		}
		if err := gapCancelHistory(ctx, ns, runs[1], apis, 10); err != nil {
			return err
		}
	}
	if !expiry && !canceled {
		if swapHistory != nil {
			// Age the stable reader past the default deletion interval before
			// closing the gap, without polling away the queued neighbor.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(17 * time.Second):
			}
		}
		head, err = poll(0, "root")
		if err != nil {
			return err
		}
		if err := durable("head", false); err != nil {
			return err
		}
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
	if _, err := awaitMultipart(ctx, ns, next, q.Name, apis, kind, 0, rootPollers, false); err != nil {
		return err
	}
	if expiry || canceled {
		if err := durable("reloaded", false); err != nil {
			return err
		}
	}
	if err := durable("drained", false); err != nil {
		return err
	}
	complete := func(i int, token []byte) error {
		if startedCancel && i == 1 {
			req := &wf.RespondActivityTaskCanceledRequest{Namespace: ns, TaskToken: token, Identity: "local", Details: payloads.EncodeString("gap-stopped")}
			finish, replay := rustAPI, goAPI
			if swapHistory != nil && os.Getenv("CHASM_RUST_HISTORY") != "true" {
				finish, replay = goAPI, rustAPI
			}
			if _, err := finish.RespondActivityTaskCanceled(ctx, req); err != nil {
				return err
			}
			if _, err := replay.RespondActivityTaskCanceled(ctx, req); status.Code(err) != codes.NotFound {
				return fmt.Errorf("replayed cancellation: %v", err)
			}
			return gapWorkflowTask(ctx, goAPI, ns, workflowQueues[i], runs[i], nil, 14, false)
		}
		if canceled && i == 0 {
			return gapWorkflowTask(ctx, rustAPI, ns, workflowQueues[i], runs[i], nil, 13, false)
		}
		if expiry && i == 0 {
			return gapWorkflowTask(ctx, rustAPI, ns, workflowQueues[i], runs[i], nil, 8, false)
		}
		if activity {
			if _, err := apis[i%2].RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: token}); err != nil {
				return err
			}
			return gapWorkflowTask(ctx, apis[1-i%2], ns, workflowQueues[i], runs[i], nil, 9, false)
		}
		command := &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}
		if _, err := apis[i%2].RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: token, Commands: []*cmd.Command{command}}); err != nil {
			return err
		}
		return nil
	}
	checkHistory := func(i int) error {
		if startedCancel && i == 1 {
			return gapCancelHistory(ctx, ns, runs[i], apis, 16)
		}
		if canceled && i == 0 {
			return gapCancelHistory(ctx, ns, runs[i], apis, 15)
		}
		if expiry && i == 0 {
			return gapExpiryHistory(ctx, ns, runs[i], apis, 10)
		}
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
	if swapHistory == nil {
		if err := replace("flushed", owner); err != nil {
			return err
		}
		if _, err := awaitMultipart(ctx, ns, owner, q.Name, apis, kind, 0, map[string]bool{}, false); err != nil {
			return err
		}
		if err := durable("empty", false); err != nil {
			return err
		}
	}
	// Let the reader age beyond the default deletion interval while checking
	// for old work. No worker is waiting when the fresh write is submitted.
	if err := emptyPoll(17 * time.Second); err != nil {
		return err
	}
	freshOwner := owner
	if both {
		freshOwner = next
	}
	if err := enqueue(2, freshOwner, 1, rootPollers); err != nil {
		return err
	}
	if swapHistory != nil {
		if err := awaitRestoreFor(ctx, 90*time.Second, "Gap one unacknowledged fresh task", func(context.Context) error {
			return durable("fresh", false)
		}); err != nil {
			return err
		}
	} else if err := durable("fresh", false); err != nil {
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
	if _, err := awaitMultipart(ctx, ns, freshOwner, q.Name, apis, kind, 0, rootPollers, false); err != nil {
		return err
	}
	for i := range runs {
		if err := checkHistory(i); err != nil {
			return err
		}
	}
	if swapHistory != nil {
		return awaitRestoreFor(ctx, 90*time.Second, "Gap stable Matching cleanup", func(context.Context) error {
			return durable("final", false)
		})
	}
	if err := replace("final", next); err != nil {
		return err
	}
	fmt.Printf("Gap verified %s to %s back to %s type=%d ids=%v\n", owner, next, owner, kind, ids)
	return nil
}

// Workflow tasks use separate private queues with ordinary routing. Only the
// scheduled activity participates in the child partition handoff.
func gapWorkflowTask(ctx context.Context, api wf.WorkflowServiceClient, ns string, queue *tq.TaskQueue, run *common.WorkflowExecution, activityQueue *tq.TaskQueue, started int64, expire bool) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	command := &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}
	if activityQueue != nil {
		a := &cmd.ScheduleActivityTaskCommandAttributes{ActivityId: "probe", ActivityType: &common.ActivityType{Name: "gap"}, TaskQueue: activityQueue, StartToCloseTimeout: durationpb.New(3 * time.Minute)}
		if expire {
			a.ScheduleToStartTimeout = durationpb.New(gapExpiryDelay)
		}
		command = &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}
	}
	task, err := api.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: "gap-workflow"})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || task.GetStartedEventId() != started || task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("expected workflow %v event %d got %v event %d attempt %d: %v", run, started, task.GetWorkflowExecution(), task.GetStartedEventId(), task.GetAttempt(), err)
	}
	_, err = api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: task.TaskToken, Commands: []*cmd.Command{command}})
	return err
}

const gapExpiryDelay = 30 * time.Second

func gapExpiryHistory(ctx context.Context, ns string, run *common.WorkflowExecution, apis []wf.WorkflowServiceClient, size int) error {
	want := []enums.EventType{
		enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enums.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
		enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
	}
	var first *wf.GetWorkflowExecutionHistoryResponse
	for _, api := range apis {
		res, err := api.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: run})
		events := res.GetHistory().GetEvents()
		if err != nil || len(events) != size || len(res.NextPageToken) != 0 || first != nil && !proto.Equal(first.History, res.History) {
			return fmt.Errorf("expiry history %v expected %d events got %d: %v", run, size, len(events), err)
		}
		for i, event := range events {
			if event.EventId != int64(i+1) || event.EventType != want[i] {
				return fmt.Errorf("unexpected expiry event %v", event)
			}
		}
		a := events[4].GetActivityTaskScheduledEventAttributes()
		if a.GetActivityId() != "probe" || a.GetWorkflowTaskCompletedEventId() != 4 || a.GetScheduleToStartTimeout().AsDuration() != gapExpiryDelay {
			return fmt.Errorf("unexpected activity schedule %v", a)
		}
		if size >= 7 {
			t := events[5].GetActivityTaskTimedOutEventAttributes()
			elapsed := events[5].EventTime.AsTime().Sub(events[4].EventTime.AsTime())
			if t.GetScheduledEventId() != 5 || t.GetStartedEventId() != 0 || t.GetFailure().GetTimeoutFailureInfo().GetTimeoutType() != enums.TIMEOUT_TYPE_SCHEDULE_TO_START || elapsed < gapExpiryDelay-time.Millisecond {
				return fmt.Errorf("unexpected expiry after %v: %v", elapsed, t)
			}
			if first == nil && size == 7 {
				fmt.Printf("Gap expiry run=%s elapsed=%s retry=%s\n", run.RunId, elapsed, t.GetRetryState())
			}
		}
		if size == 10 && (events[7].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 7 || events[8].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 8 || events[9].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 9) {
			return fmt.Errorf("unexpected completion links for %v", run)
		}
		first = res
	}
	return nil
}

func requestGapCancel(ctx context.Context, ns string, run *common.WorkflowExecution, queue *tq.TaskQueue, apis []wf.WorkflowServiceClient) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	if _, err := apis[1].SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: run, SignalName: "cancel-head", RequestId: run.RunId}); err != nil {
		return err
	}
	task, err := apis[0].PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: "gap-cancel"})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) || task.GetStartedEventId() != 8 || task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0 {
		return fmt.Errorf("cancel workflow task for %v got %v event %d: %v", run, task.GetWorkflowExecution(), task.GetStartedEventId(), err)
	}
	command := &cmd.Command{CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK, Attributes: &cmd.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &cmd.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: 5}}}
	if _, err := apis[1].RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, Identity: "gap-cancel", TaskToken: task.TaskToken, Commands: []*cmd.Command{command}}); err != nil {
		return err
	}
	return nil
}

func gapCancelHistory(ctx context.Context, ns string, run *common.WorkflowExecution, apis []wf.WorkflowServiceClient, size int) error {
	want := []enums.EventType{
		enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enums.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
		enums.EVENT_TYPE_ACTIVITY_TASK_CANCELED, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
	}
	if size == 16 {
		want = slices.Insert(want, 10, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
	}
	var first *wf.GetWorkflowExecutionHistoryResponse
	for _, api := range apis {
		res, err := api.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: run})
		events := res.GetHistory().GetEvents()
		if err != nil || len(events) != size || len(res.NextPageToken) != 0 || first != nil && !proto.Equal(first.History, res.History) {
			return fmt.Errorf("cancel history %v expected %d events got %d: %v", run, size, len(events), err)
		}
		for i, event := range events {
			if event.EventId != int64(i+1) || event.EventType != want[i] {
				return fmt.Errorf("unexpected cancellation event %v", event)
			}
		}
		r := events[9].GetActivityTaskCancelRequestedEventAttributes()
		if events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != "probe" || events[5].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "cancel-head" || r.GetScheduledEventId() != 5 || r.GetWorkflowTaskCompletedEventId() != 9 {
			return fmt.Errorf("unexpected cancel request %v", r)
		}
		first = res
		if size == 10 {
			continue
		}
		started, identity, details := int64(0), "gap-cancel", "ACTIVITY_ID_NOT_STARTED"
		if size == 16 {
			s := events[10].GetActivityTaskStartedEventAttributes()
			if s.GetScheduledEventId() != 5 || s.GetAttempt() != 1 || s.GetIdentity() != "local" {
				return fmt.Errorf("unexpected activity start %v", s)
			}
			started, identity, details = 11, "local", "gap-stopped"
		}
		a := events[len(want)-5].GetActivityTaskCanceledEventAttributes()
		if a.GetScheduledEventId() != 5 || a.GetStartedEventId() != started || a.GetLatestCancelRequestedEventId() != 10 || a.GetIdentity() != identity || !proto.Equal(a.GetDetails(), payloads.EncodeString(details)) {
			return fmt.Errorf("unexpected activity cancellation %v %v", r, a)
		}
		if size == len(want) && (events[size-3].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != int64(size-3) || events[size-2].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != int64(size-2) || events[size-1].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != int64(size-1)) {
			return fmt.Errorf("unexpected completion links for %v", run)
		}
	}
	return nil
}
