package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func HistoryEagerOwner(initial, name string) Scenario {
	return Scenario{Name: name, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("EAGER_RUST_RESTART_ONLY") == "true" {
			if initial != cluster.Rust {
				return fmt.Errorf("Rust restart requires an initial Rust History owner")
			}
			return eagerOwnerSwap(ctx, env, cluster.Rust, cluster.Rust, name)
		}
		if err := eagerOwnerSwap(ctx, env, initial, cluster.Go, name); err != nil {
			return err
		}
		if initial == cluster.Rust {
			if name == "history_eager_retry_backoff" || name == "history_eager_retry_started" {
				if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
					return err
				}
			}
			return eagerOwnerSwap(ctx, env, cluster.Go, cluster.Rust, name)
		}
		return nil
	}}
}

func eagerOwnerSwap(ctx context.Context, env *Env, first, second, name string) error {
	cancelActivity := name == "history_eager_heartbeat_cancel"
	backoffSwap := name == "history_eager_retry_backoff"
	startedSwap := name == "history_eager_retry_started"
	retryHeartbeat := name == "history_eager_heartbeat_retry" || backoffSwap || startedSwap
	id := uuid.NewString()
	queue, activityQueue := "owner-wf-"+id, "owner-act-"+id
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, "eager-owner")
	if err != nil {
		return err
	}
	task, err := env.pollWorkflow(ctx, queue)
	if err != nil {
		return err
	}
	input, err := converter.GetDefaultDataConverter().ToPayloads(id)
	if err != nil {
		return err
	}
	service := env.Client.WorkflowService()
	complete := func(token []byte, command *commandpb.Command) (*wf.RespondWorkflowTaskCompletedResponse, error) {
		return service.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, Identity: "transfer-eval", TaskToken: token, Commands: []*commandpb.Command{command},
		})
	}
	var heartbeatTimeout *durationpb.Duration
	var retryPolicy *commonpb.RetryPolicy
	if cancelActivity {
		heartbeatTimeout = durationpb.New(90 * time.Second)
	} else if retryHeartbeat {
		heartbeatTimeout = durationpb.New(30 * time.Second)
		retryPolicy = &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 2}
		if backoffSwap {
			retryPolicy.InitialInterval = durationpb.New(30 * time.Second)
		}
	}
	grant, err := complete(task.TaskToken, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				RequestEagerExecution: true,
				ActivityId:            id,
				ActivityType:          &commonpb.ActivityType{Name: "owner"},
				TaskQueue:             &taskqueuepb.TaskQueue{Name: activityQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				Input:                 input,
				StartToCloseTimeout:   durationpb.New(2 * time.Minute),
				HeartbeatTimeout:      heartbeatTimeout,
				RetryPolicy:           retryPolicy,
			},
		},
	})
	if err != nil {
		return err
	}
	if len(grant.ActivityTasks) != 1 {
		return fmt.Errorf("inline grants: %d", len(grant.ActivityTasks))
	}
	activity := grant.ActivityTasks[0]
	if err := env.isFirstDelivery(run, activity.WorkflowExecution, activity.Attempt); err != nil {
		return err
	}
	var token tokenpb.Task
	if err := proto.Unmarshal(activity.TaskToken, &token); err != nil {
		return err
	}
	if token.RunId != run.GetRunID() || token.WorkflowId != id || token.ActivityId != id || token.Attempt != 1 || token.Clock == nil || !proto.Equal(activity.Input, input) {
		return fmt.Errorf("invalid inline identity or payload")
	}
	checkpoint, err := converter.GetDefaultDataConverter().ToPayloads("checkpoint-" + id)
	if err != nil {
		return err
	}
	beat := func(wantCancel bool) error {
		response, err := service.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{
			Namespace: env.Namespace, Identity: "transfer-eval", TaskToken: activity.TaskToken, Details: checkpoint,
		})
		if err != nil || response == nil || response.CancelRequested != wantCancel || response.ActivityPaused || response.ActivityReset {
			return fmt.Errorf("heartbeat want cancel=%t got %v: %v", wantCancel, response, err)
		}
		return nil
	}
	if heartbeatTimeout != nil {
		if err := beat(false); err != nil {
			return err
		}
	}
	before := env.Cluster.PIDs()
	if err := env.Cluster.CrashService("history"); err != nil {
		return err
	}
	const pending = `SELECT encode(data,'hex') FROM activity_info_maps WHERE workflow_id=:'wid';`
	stored, err := chainSQL(ctx, id, pending)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(stored)
	if err != nil {
		return err
	}
	var info persistencepb.ActivityInfo
	if err := proto.Unmarshal(data, &info); err != nil {
		return err
	}
	if info.ActivityId != id || info.Attempt != 1 || info.StartedTime == nil || info.StartedEventId == 0 || info.ScheduledEventId != token.ScheduledEventId || !proto.Equal(info.StartedClock, token.Clock) {
		return fmt.Errorf("persisted grant mismatch: attempt=%d scheduled=%d started=%d clockMatch=%t", info.Attempt, info.ScheduledEventId, info.StartedEventId, proto.Equal(info.StartedClock, token.Clock))
	}
	if heartbeatTimeout != nil && (info.CancelRequested || info.LastHeartbeatUpdateTime == nil || !proto.Equal(info.LastHeartbeatDetails, checkpoint)) {
		return fmt.Errorf("missing pre-crash checkpoint or premature cancellation")
	}
	restart := func(owner string) error {
		if err := env.Cluster.StartStoppedHistory(ctx, owner); err != nil {
			return err
		}
		after := env.Cluster.PIDs()
		for _, peer := range []string{"frontend", "matching", "worker"} {
			if before[peer] <= 0 || before[peer] != after[peer] {
				return fmt.Errorf("changed peer %s", peer)
			}
		}
		actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", after["history"]))
		if err != nil {
			return err
		}
		expected, err := os.Stat(os.Getenv(strings.ToUpper(owner) + "_SERVER"))
		if err != nil || !os.SameFile(actual, expected) || before["history"] == after["history"] {
			return fmt.Errorf("wrong replacement %s: %v", owner, err)
		}
		before = after
		return nil
	}
	if err := restart(second); err != nil {
		return err
	}
	desc, err := env.Client.DescribeWorkflowExecution(ctx, id, run.GetRunID())
	if err != nil {
		return err
	}
	if len(desc.PendingActivities) != 1 || desc.PendingActivities[0].ActivityId != id || desc.PendingActivities[0].Attempt != 1 || desc.PendingActivities[0].State != enumspb.PENDING_ACTIVITY_STATE_STARTED {
		return fmt.Errorf("replacement did not recover running grant")
	}
	if current, err := chainSQL(ctx, id, pending); err != nil || current != stored {
		return fmt.Errorf("recovery changed activity row: %v", err)
	}
	finish := func() error {
		_, err := service.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, Identity: "transfer-eval", TaskToken: activity.TaskToken, Result: input})
		return err
	}
	if heartbeatTimeout != nil && !proto.Equal(desc.PendingActivities[0].HeartbeatDetails, checkpoint) {
		return fmt.Errorf("replacement lost heartbeat details")
	}
	const duplicate = "invalid activityID or activity already timed out or invoking workflow is completed"
	wantAttempt := int32(1)
	if retryHeartbeat {
		deadline := info.LastHeartbeatUpdateTime.AsTime().Add(heartbeatTimeout.AsDuration())
		if !time.Now().Before(deadline) {
			return fmt.Errorf("replacement recovered after heartbeat deadline")
		}
		if backoffSwap {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Until(deadline)):
			}
			var backingOff persistencepb.ActivityInfo
			var snapshot string
			if err := eventually(ctx, 15*time.Second, func() error {
				row, err := chainSQL(ctx, id, pending)
				if err != nil {
					return err
				}
				encoded, err := hex.DecodeString(row)
				if err != nil {
					return err
				}
				if err := proto.Unmarshal(encoded, &backingOff); err != nil {
					return err
				}
				snapshot = row
				return equal("persisted retry attempt", backingOff.Attempt, int32(2))
			}); err != nil {
				return err
			}
			due := backingOff.GetScheduledTime().AsTime()
			if backingOff.StartedEventId != 0 || backingOff.ScheduledEventId != token.ScheduledEventId || backingOff.ActivityId != id || !proto.Equal(backingOff.LastHeartbeatDetails, checkpoint) || backingOff.GetRetryLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enumspb.TIMEOUT_TYPE_HEARTBEAT || !time.Now().Before(due) {
				return fmt.Errorf("invalid heartbeat backoff: started=%d due=%v checkpoint=%t cause=%v", backingOff.StartedEventId, due, proto.Equal(backingOff.LastHeartbeatDetails, checkpoint), backingOff.GetRetryLastFailure())
			}
			if err := env.Cluster.CrashService("history"); err != nil {
				return err
			}
			if err := restart(first); err != nil {
				return err
			}
			recovered, err := env.Client.DescribeWorkflowExecution(ctx, id, run.GetRunID())
			if err != nil {
				return err
			}
			if len(recovered.PendingActivities) != 1 || recovered.PendingActivities[0].ActivityId != id || recovered.PendingActivities[0].Attempt != 2 || recovered.PendingActivities[0].State != enumspb.PENDING_ACTIVITY_STATE_SCHEDULED || !proto.Equal(recovered.PendingActivities[0].NextAttemptScheduleTime, backingOff.ScheduledTime) {
				return fmt.Errorf("replacement did not recover scheduled retry: %v", recovered.PendingActivities)
			}
			if current, err := chainSQL(ctx, id, pending); err != nil || current != snapshot || !time.Now().Before(due) {
				return fmt.Errorf("retry changed or due before recovery: unchanged=%t remaining=%s err=%v", current == snapshot, time.Until(due), err)
			}
			deadline = due
		}
		retry, err := service.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{
			Namespace: env.Namespace, Identity: "retry-worker", TaskQueue: &taskqueuepb.TaskQueue{Name: activityQueue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		})
		if err != nil {
			return err
		}
		if time.Now().Before(deadline) || retry.Attempt != 2 || retry.ActivityId != id || !proto.Equal(retry.WorkflowExecution, activity.WorkflowExecution) || !proto.Equal(retry.HeartbeatDetails, checkpoint) || !proto.Equal(retry.Input, input) {
			return fmt.Errorf("retry attempt=%d checkpoint=%t elapsed=%s", retry.Attempt, proto.Equal(retry.HeartbeatDetails, checkpoint), time.Since(info.LastHeartbeatUpdateTime.AsTime()))
		}
		var next tokenpb.Task
		if err := proto.Unmarshal(retry.TaskToken, &next); err != nil {
			return err
		}
		if next.Attempt != 2 || next.ScheduledEventId != token.ScheduledEventId || next.RunId != token.RunId || next.ActivityId != token.ActivityId {
			return fmt.Errorf("retry token does not identify original schedule")
		}
		if startedSwap {
			if err := env.Cluster.CrashService("history"); err != nil {
				return err
			}
			snapshot, err := chainSQL(ctx, id, pending)
			if err != nil {
				return err
			}
			encoded, err := hex.DecodeString(snapshot)
			if err != nil {
				return err
			}
			var started persistencepb.ActivityInfo
			if err := proto.Unmarshal(encoded, &started); err != nil {
				return err
			}
			if started.Attempt != 2 || started.ActivityId != id || started.ScheduledEventId != token.ScheduledEventId || started.StartedTime == nil || started.StartedEventId == 0 || next.Clock == nil || !proto.Equal(started.StartedClock, next.Clock) {
				return fmt.Errorf("persisted retry start mismatch: attempt=%d scheduled=%d started=%d clockMatch=%t", started.Attempt, started.ScheduledEventId, started.StartedEventId, proto.Equal(started.StartedClock, next.Clock))
			}
			if !proto.Equal(started.LastHeartbeatDetails, checkpoint) || started.GetRetryLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enumspb.TIMEOUT_TYPE_HEARTBEAT {
				return fmt.Errorf("started retry lost checkpoint or heartbeat failure")
			}
			if err := restart(first); err != nil {
				return err
			}
			recovered, err := env.Client.DescribeWorkflowExecution(ctx, id, run.GetRunID())
			if err != nil {
				return err
			}
			if len(recovered.PendingActivities) != 1 || recovered.PendingActivities[0].ActivityId != id || recovered.PendingActivities[0].Attempt != 2 || recovered.PendingActivities[0].State != enumspb.PENDING_ACTIVITY_STATE_STARTED {
				return fmt.Errorf("replacement did not recover started retry")
			}
			due := started.StartedTime.AsTime().Add(heartbeatTimeout.AsDuration())
			if current, err := chainSQL(ctx, id, pending); err != nil || current != snapshot || !time.Now().Before(due) {
				return fmt.Errorf("started retry recovery: unchanged=%t remaining=%s err=%v", current == snapshot, time.Until(due), err)
			}
		}
		var stale *serviceerror.NotFound
		if err := finish(); !errors.As(err, &stale) || stale.Error() != duplicate {
			return fmt.Errorf("stale eager token: %T %v", err, err)
		}
		wantAttempt = 2
		finish = func() error {
			_, err := service.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, Identity: "retry-worker", TaskToken: retry.TaskToken, Result: input})
			return err
		}
	}
	if cancelActivity {
		if err := beat(false); err != nil {
			return err
		}
		if err := env.Client.SignalWorkflow(ctx, id, run.GetRunID(), "request-cancel", nil); err != nil {
			return err
		}
		cancelTask, err := env.pollWorkflow(ctx, queue)
		if err != nil {
			return err
		}
		if _, err := complete(cancelTask.TaskToken, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
			Attributes:  &commandpb.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &commandpb.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: token.ScheduledEventId}},
		}); err != nil {
			return err
		}
		if err := beat(true); err != nil {
			return err
		}
		finish = func() error {
			_, err := service.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: env.Namespace, Identity: "transfer-eval", TaskToken: activity.TaskToken, Details: checkpoint})
			return err
		}
	}
	if err := finish(); err != nil {
		return err
	}
	err = finish()
	var missing *serviceerror.NotFound
	if !errors.As(err, &missing) || serviceerror.ToStatus(missing).Code() != codes.NotFound || missing.Error() != duplicate {
		return fmt.Errorf("duplicate completion: %T %v", err, err)
	}
	last, err := env.pollWorkflow(ctx, queue)
	if err != nil {
		return err
	}
	var started, requested int64
	var linked bool
	for _, event := range last.GetHistory().GetEvents() {
		if start := event.GetActivityTaskStartedEventAttributes(); start != nil && start.ScheduledEventId == token.ScheduledEventId && start.Attempt == wantAttempt {
			if retryHeartbeat && start.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType() != enumspb.TIMEOUT_TYPE_HEARTBEAT {
				return fmt.Errorf("retry missing heartbeat timeout failure: %v", start.GetLastFailure())
			}
			started = event.EventId
		}
		if request := event.GetActivityTaskCancelRequestedEventAttributes(); request != nil {
			if !cancelActivity || requested != 0 || request.ScheduledEventId != token.ScheduledEventId {
				return fmt.Errorf("unexpected activity cancellation request")
			}
			requested = event.EventId
		}
		if canceled := event.GetActivityTaskCanceledEventAttributes(); canceled != nil {
			if !cancelActivity || requested == 0 || started == 0 || canceled.LatestCancelRequestedEventId != requested || canceled.StartedEventId != started || canceled.ScheduledEventId != token.ScheduledEventId || canceled.Identity != "transfer-eval" || !proto.Equal(canceled.Details, checkpoint) {
				return fmt.Errorf("cancellation linkage or checkpoint changed")
			}
			linked = true
		}
		if done := event.GetActivityTaskCompletedEventAttributes(); done != nil {
			if cancelActivity || started == 0 || done.StartedEventId != started || done.ScheduledEventId != token.ScheduledEventId || !proto.Equal(done.Result, input) {
				return fmt.Errorf("completion linkage or payload changed")
			}
			linked = true
		}
	}
	if !linked {
		return fmt.Errorf("missing linked eager completion")
	}
	_, err = complete(last.TaskToken, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{Result: input},
		},
	})
	if err != nil {
		return err
	}
	if err := wantResult(ctx, run, id); err != nil {
		return err
	}
	terminal := enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED
	if cancelActivity {
		terminal = enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED
		if err := env.wantEvents(ctx, run, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED, 1); err != nil {
			return err
		}
	}
	for _, kind := range []enumspb.EventType{enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, terminal} {
		if err := env.wantEvents(ctx, run, kind, 1); err != nil {
			return err
		}
	}
	if current, err := chainSQL(ctx, id, pending); err != nil || current != "" {
		return fmt.Errorf("activity row not cleared: %v", err)
	}
	if retryHeartbeat {
		for _, kind := range []enumspb.EventType{enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED} {
			if err := env.wantEvents(ctx, run, kind, 0); err != nil {
				return err
			}
		}
		if backoffSwap {
			fmt.Printf("eager backoff %s->%s->%s recovered checkpoint timeout=Heartbeat attempt=2 stale=NotFound duplicate=NotFound terminal=1\n", first, second, first)
		} else if startedSwap {
			fmt.Printf("eager started %s->%s->%s recovered checkpoint timeout=Heartbeat attempt=2 stale=NotFound duplicate=NotFound terminal=1\n", first, second, first)
		} else {
			fmt.Printf("eager retry %s->%s recovered checkpoint timeout=Heartbeat attempt=2 stale=NotFound duplicate=NotFound terminal=1\n", first, second)
		}
		return nil
	}
	rows, err := chainSQL(ctx, activityQueue, `SELECT (SELECT count(*) FROM tasks WHERE position(convert_to(:'wid', 'UTF8') IN task_queue_id)>0) + (SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'wid', 'UTF8') IN task_queue_id)>0);`)
	if err != nil || rows != "0" {
		return fmt.Errorf("unexpected Matching backlog %q: %v", rows, err)
	}
	if cancelActivity {
		fmt.Printf("eager heartbeat %s->%s recovered checkpoint cancel=false,false,true canceled=1 duplicate=NotFound backlog=0\n", first, second)
	} else {
		fmt.Printf("eager owner %s->%s recovered original token attempt=1 duplicate=NotFound backlog=0\n", first, second)
	}
	return nil
}
