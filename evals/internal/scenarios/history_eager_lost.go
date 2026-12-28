package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	queue "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/tasktoken"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func HistoryEagerLost(name, initial string) Scenario {
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		owner := initial
		retryOnly := name == "history_eager_lost_cancel" || name == "history_eager_completion_loss" || name == "history_eager_failure_loss"
		policies := []int32{2, 1}
		if retryOnly {
			policies = []int32{2}
		}
		for _, attempts := range policies {
			next := owner
			if name == "history_eager_lost_swap" || retryOnly {
				next = cluster.Rust
				if owner == cluster.Rust {
					next = cluster.Go
				}
			}
			if err := lostEagerGrant(ctx, env, attempts, owner, next, name); err != nil {
				return fmt.Errorf("lost eager grant %s->%s maximum=%d: %w", owner, next, attempts, err)
			}
			owner = next
		}
		return nil
	}}
}

func lostEagerGrant(ctx context.Context, env *Env, attempts int32, owner, replacement, name string) error {
	cancelRetry := name == "history_eager_lost_cancel"
	loseCompletion := name == "history_eager_completion_loss"
	loseFailure := name == "history_eager_failure_loss"
	timeout := 6 * time.Second
	if owner != replacement {
		timeout = 25 * time.Second
	}
	delay := 3 * time.Second
	if cancelRetry || loseFailure {
		delay = 23 * time.Second
	}
	id := uuid.NewString()
	workflow := resetWorkflow{env: env, id: id, queue: "lost-wf-" + id}
	activityQueue := &queue.TaskQueue{Name: "lost-act-" + id, Kind: enums.TASK_QUEUE_KIND_NORMAL}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: workflow.queue}, "lost-eager")
	if err != nil {
		return err
	}
	task, err := workflow.poll(ctx, run.GetRunID())
	if err != nil || task.GetStartedEventId() != 3 {
		return fmt.Errorf("initial workflow task: %v", err)
	}
	read := func() (*persistence.ActivityInfo, error) {
		row, err := chainSQL(ctx, id, `SELECT encode(data,'hex') FROM activity_info_maps WHERE workflow_id=:'wid';`)
		if err != nil || row == "" {
			return nil, err
		}
		data, err := hex.DecodeString(row)
		var info persistence.ActivityInfo
		if err != nil || proto.Unmarshal(data, &info) != nil || info.ActivityId != id || info.ScheduledEventId != 5 {
			return nil, fmt.Errorf("invalid persisted activity: %v", err)
		}
		return &info, nil
	}
	noBacklog := func() error {
		rows, err := chainSQL(ctx, activityQueue.Name, `SELECT (SELECT count(*) FROM tasks WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0)
            + (SELECT count(*) FROM tasks_v2 WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0);`)
		if err != nil || rows != "0" {
			return fmt.Errorf("unexpected Matching backlog %q: %v", rows, err)
		}
		return nil
	}
	input := payloads.EncodeString(id)
	var due time.Time
	var onCompleted func() error
	var onFailed func() error
	drop := func(call context.Context, method string, request, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := invoke(call, method, request, reply, conn, opts...); err != nil {
			return err
		}
		if failed, ok := reply.(*wf.RespondActivityTaskFailedResponse); ok && onFailed != nil {
			if !proto.Equal(failed, &wf.RespondActivityTaskFailedResponse{}) {
				return fmt.Errorf("unexpected failure acknowledgement: %v", failed)
			}
			if err := onFailed(); err != nil {
				return err
			}
			onFailed = nil
			failed.Reset()
			return status.Error(codes.Unavailable, "eval dropped committed activity failure")
		}
		if completed, ok := reply.(*wf.RespondActivityTaskCompletedResponse); ok && onCompleted != nil {
			if err := onCompleted(); err != nil {
				return err
			}
			onCompleted = nil
			completed.Reset()
			return status.Error(codes.Unavailable, "eval dropped committed activity completion")
		}
		response, ok := reply.(*wf.RespondWorkflowTaskCompletedResponse)
		if !ok || !due.IsZero() {
			return nil
		}
		if len(response.ActivityTasks) != 1 {
			return fmt.Errorf("unexpected grant count %d", len(response.ActivityTasks))
		}
		grant := response.ActivityTasks[0]
		token, err := tasktoken.NewSerializer().Deserialize(grant.GetTaskToken())
		if err != nil || token.GetRunId() != run.GetRunID() || token.GetScheduledEventId() != 5 || token.GetAttempt() != 1 || token.GetClock() == nil || grant.GetActivityId() != id || !proto.Equal(grant.GetInput(), input) {
			return fmt.Errorf("unexpected first grant: %v", err)
		}
		stored, err := read()
		if err != nil || stored.GetAttempt() != 1 || stored.GetStartedEventId() != common.TransientEventID || stored.GetStartedTime() == nil || !proto.Equal(stored.GetStartedClock(), token.Clock) {
			return fmt.Errorf("grant not durable started=%d attempt=%d: %v", stored.GetStartedEventId(), stored.GetAttempt(), err)
		}
		due = stored.StartedTime.AsTime().Add(timeout)
		if loseCompletion || loseFailure {
			return nil
		}
		response.Reset()
		return status.Error(codes.Unavailable, "eval dropped committed eager response")
	}
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(drop))
	if err != nil {
		return err
	}
	defer conn.Close()
	api := wf.NewWorkflowServiceClient(conn)
	schedule := &command.ScheduleActivityTaskCommandAttributes{
		ActivityId: id, ActivityType: &commonpb.ActivityType{Name: "lost"}, TaskQueue: activityQueue, RequestEagerExecution: true, Input: input,
		StartToCloseTimeout: durationpb.New(timeout), ScheduleToCloseTimeout: durationpb.New(time.Minute),
		RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(delay), MaximumAttempts: attempts},
	}
	completion := &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace, Identity: "lost-worker", TaskToken: task.TaskToken, Commands: []*command.Command{{
			CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &command.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
		}},
	}
	response, err := api.RespondWorkflowTaskCompleted(ctx, completion)
	if loseCompletion || loseFailure {
		if err != nil || due.IsZero() || len(response.GetActivityTasks()) != 1 {
			return fmt.Errorf("inline activity not delivered: %v", err)
		}
	} else if response != nil || due.IsZero() || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "eval dropped committed eager response" {
		return fmt.Errorf("response loss not observed: %v", err)
	}
	snapshot := func(next, pending int) (string, error) {
		return repairRows(ctx, "", run, fmt.Sprintf(`SELECT to_jsonb(e), to_jsonb(c),
                (SELECT jsonb_agg(to_jsonb(a) ORDER BY schedule_id) FROM activity_info_maps a WHERE a.run_id=e.run_id),
                (SELECT jsonb_agg(to_jsonb(n) ORDER BY branch_id,node_id,txn_id) FROM history_node n WHERE n.tree_id=e.run_id)
                FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
                WHERE e.workflow_id=:'wid' AND e.run_id=uuid_send(:'rid'::uuid) AND e.next_event_id=%d
                AND (SELECT count(*) FROM activity_info_maps a WHERE a.run_id=e.run_id)=%d
                AND EXISTS (SELECT 1 FROM history_node n WHERE n.tree_id=e.run_id);`, next, pending))
	}
	takeover := func(from, to string, next, pending int, baseline string, deadline time.Time) error {
		before := env.Cluster.PIDs()
		if err := env.Cluster.CrashService("history"); err != nil {
			return err
		}
		if stopped, err := snapshot(next, pending); err != nil || stopped != baseline {
			return fmt.Errorf("state changed while stopped next=%d: %v", next, err)
		}
		if err := env.Cluster.StartStoppedHistory(ctx, to); err != nil {
			return err
		}
		after := env.Cluster.PIDs()
		for _, peer := range []string{"frontend", "matching", "worker"} {
			if before[peer] <= 0 || before[peer] != after[peer] {
				return fmt.Errorf("changed peer %s", peer)
			}
		}
		if before["history"] == after["history"] {
			return fmt.Errorf("unchanged History PID")
		}
		desc, err := env.Client.DescribeWorkflowExecution(ctx, id, run.GetRunID())
		if err != nil || len(desc.GetPendingActivities()) != pending {
			return fmt.Errorf("replacement pending=%d want=%d: %v", len(desc.GetPendingActivities()), pending, err)
		}
		if loseFailure {
			activity := desc.PendingActivities[0]
			if activity.ActivityId != id || activity.Attempt != 2 || activity.State != enums.PENDING_ACTIVITY_STATE_SCHEDULED || !activity.NextAttemptScheduleTime.AsTime().Equal(deadline) {
				return fmt.Errorf("replacement did not recover scheduled retry: %v", activity)
			}
		} else if pending == 1 && (desc.PendingActivities[0].ActivityId != id || desc.PendingActivities[0].Attempt != 1 || desc.PendingActivities[0].State != enums.PENDING_ACTIVITY_STATE_STARTED) {
			return fmt.Errorf("replacement did not recover running grant")
		}
		if recovered, err := snapshot(next, pending); err != nil || recovered != baseline {
			return fmt.Errorf("state changed on takeover next=%d: %v", next, err)
		}
		fmt.Printf("lost eager takeover run=%s %s:%d->%s:%d peers stable SQL unchanged next=%d pending=%d remaining=%s\n", run.GetRunID(), from, before["history"], to, after["history"], next, pending, time.Until(deadline))
		return nil
	}
	if loseCompletion {
		if err := noBacklog(); err != nil {
			return err
		}
		finish := &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, Identity: "lost-worker", TaskToken: response.ActivityTasks[0].TaskToken, Result: payloads.EncodeString("done-" + id)}
		var committed string
		onCompleted = func() error {
			rows, err := snapshot(9, 0)
			if err != nil || rows == "" {
				return fmt.Errorf("missing committed completion: %v", err)
			}
			committed = rows
			return nil
		}
		reply, err := api.RespondActivityTaskCompleted(ctx, finish)
		if reply != nil || committed == "" || onCompleted != nil || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "eval dropped committed activity completion" {
			return fmt.Errorf("activity completion loss not observed: %v", err)
		}
		events, err := workflow.history(ctx, run.GetRunID())
		if err != nil || len(events) != 8 || events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != id || events[7].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("unexpected committed history length=%d: %v", len(events), err)
		}
		started := events[5].GetActivityTaskStartedEventAttributes()
		completed := events[6].GetActivityTaskCompletedEventAttributes()
		if started.GetScheduledEventId() != 5 || started.GetAttempt() != 1 || started.LastFailure != nil || completed.GetScheduledEventId() != 5 || completed.GetStartedEventId() != 6 || completed.GetIdentity() != finish.Identity || !proto.Equal(completed.GetResult(), finish.Result) {
			return fmt.Errorf("incorrect committed activity links %v %v", started, completed)
		}
		if err := takeover(owner, replacement, 9, 0, committed, due); err != nil {
			return err
		}
		reject := func(stage string) error {
			reply, err := api.RespondActivityTaskCompleted(ctx, finish)
			want := serviceerror.NewNotFound("invalid activityID or activity already timed out or invoking workflow is completed")
			if reply != nil || err == nil || terminalStatus(err, want) != nil {
				return fmt.Errorf("%s completion replay reply=%t status=%v", stage, reply != nil, status.Convert(err).Proto())
			}
			if current, err := snapshot(9, 0); err != nil || current != committed {
				return fmt.Errorf("%s replay changed SQL: %v", stage, err)
			}
			fmt.Printf("lost completion run=%s stage=%s NotFound=%q SQL unchanged next=9 pending=0\n", run.GetRunID(), stage, want.Error())
			return noBacklog()
		}
		if err := reject("recovered"); err != nil {
			return err
		}
		if !time.Now().Before(due) {
			return fmt.Errorf("completion replay missed original deadline %v", due)
		}
		quiet, cancel := context.WithTimeout(ctx, timeout+24*time.Second)
		timer := time.AfterFunc(timeout+time.Second, cancel)
		defer timer.Stop()
		defer cancel()
		extra, err := api.PollActivityTaskQueue(quiet, &wf.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: activityQueue, Identity: "negative-control"})
		if ctx.Err() != nil || quiet.Err() != context.Canceled || status.Code(err) != codes.Canceled || extra != nil || time.Now().Before(due.Add(delay)) {
			return fmt.Errorf("unexpected post-completion delivery or short poll: %v", err)
		}
		if err := reject("past-timeout"); err != nil {
			return err
		}
		if err := workflow.completeTask(ctx, run.GetRunID(), true); err != nil {
			return err
		}
		final, err := workflow.history(ctx, run.GetRunID())
		if err != nil || len(final) != 11 || !proto.Equal(&historypb.History{Events: events}, &historypb.History{Events: final[:8]}) || final[8].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 8 || final[9].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 9 || final[10].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 10 {
			return fmt.Errorf("unexpected final history length=%d: %v", len(final), err)
		}
		fmt.Printf("lost completion run=%s %s->%s dropped=1 schedule=5 start=6 completion=7 events=11 quiet=26s\n", run.GetRunID(), owner, replacement)
		return nil
	}
	if owner != replacement && !loseFailure {
		baseline, err := snapshot(6, 1)
		if err != nil || baseline == "" {
			return fmt.Errorf("missing committed grant: %v", err)
		}
		if err := takeover(owner, replacement, 6, 1, baseline, due); err != nil {
			return err
		}
	}
	replay := func(stage string, next, pending int) error {
		before, err := snapshot(next, pending)
		if err != nil || before == "" {
			return fmt.Errorf("%s missing replay baseline next=%d pending=%d: %v", stage, next, pending, err)
		}
		reply, err := api.RespondWorkflowTaskCompleted(ctx, completion)
		want := serviceerror.ToStatus(serviceerror.NewNotFound("Workflow task not found."))
		if reply != nil || err == nil || !proto.Equal(status.Convert(err).Proto(), want.Proto()) {
			return fmt.Errorf("%s replay response=%t grants=%d status=%v want=%v", stage, reply != nil, len(reply.GetActivityTasks()), status.Convert(err).Proto(), want.Proto())
		}
		after, err := snapshot(next, pending)
		if err != nil || before != after {
			return fmt.Errorf("%s replay changed persisted state: %v", stage, err)
		}
		fmt.Printf("lost eager replay run=%s stage=%s NotFound=%q grants=0 next=%d pending=%d SQL unchanged\n", run.GetRunID(), stage, want.Message(), next, pending)
		return nil
	}
	if err := replay("granted", 6, 1); err != nil {
		return err
	}
	if !time.Now().Before(due) {
		return fmt.Errorf("grant replay missed deadline %v", due)
	}
	if err := noBacklog(); err != nil {
		return err
	}
	want := failure.NewTimeoutFailure("activity StartToClose timeout", enums.TIMEOUT_TYPE_START_TO_CLOSE)
	var retryAt time.Time
	retryBase := due
	var rejectFailure func(string, int, int) error
	if loseFailure {
		want = &failurepb.Failure{Message: "retry-" + id, FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "RetryableEager", Details: input}}}
		failed := &wf.RespondActivityTaskFailedRequest{Namespace: env.Namespace, Identity: "lost-worker", TaskToken: response.ActivityTasks[0].TaskToken, Failure: want}
		var committed string
		onFailed = func() error {
			info, err := read()
			if err != nil || info.GetAttempt() != 2 || info.GetStartedEventId() != 0 || !proto.Equal(info.GetRetryLastFailure(), want) {
				return fmt.Errorf("retry not committed before response loss: %v failure=%v", err, info.GetRetryLastFailure())
			}
			retryAt = info.GetScheduledTime().AsTime()
			committed, err = snapshot(6, 1)
			if err != nil || committed == "" || retryAt.Before(retryBase.Add(delay)) || retryAt.After(time.Now().Add(delay)) {
				return fmt.Errorf("invalid committed retry at %v: %v", retryAt, err)
			}
			return nil
		}
		retryBase = time.Now()
		reply, err := api.RespondActivityTaskFailed(ctx, failed)
		if reply != nil || onFailed != nil || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "eval dropped committed activity failure" {
			return fmt.Errorf("activity failure loss not observed: %v", err)
		}
		if err := takeover(owner, replacement, 6, 1, committed, retryAt); err != nil {
			return err
		}
		rejectFailure = func(stage string, next, pending int) error {
			before, err := snapshot(next, pending)
			if err != nil || before == "" || (stage == "backoff" && before != committed) {
				return fmt.Errorf("%s missing retry baseline: %v", stage, err)
			}
			reply, err := api.RespondActivityTaskFailed(ctx, failed)
			missing := serviceerror.NewNotFound("invalid activityID or activity already timed out or invoking workflow is completed")
			if reply != nil || err == nil || terminalStatus(err, missing) != nil {
				return fmt.Errorf("%s failure replay reply=%t status=%v", stage, reply != nil, status.Convert(err).Proto())
			}
			if after, err := snapshot(next, pending); err != nil || before != after {
				return fmt.Errorf("%s failure replay changed SQL: %v", stage, err)
			}
			fmt.Printf("lost failure run=%s stage=%s NotFound=%q SQL unchanged next=%d pending=%d\n", run.GetRunID(), stage, missing.Error(), next, pending)
			return nil
		}
		if err := rejectFailure("backoff", 6, 1); err != nil {
			return err
		}
	}
	if err := eventually(ctx, timeout+14*time.Second, func() error {
		info, err := read()
		if err != nil {
			return err
		}
		if attempts == 1 && info == nil {
			return nil
		}
		if attempts != 2 || info.GetAttempt() != 2 || info.GetStartedEventId() != 0 || !proto.Equal(info.GetRetryLastFailure(), want) {
			return fmt.Errorf("pending attempt=%d started=%d failure=%v", info.GetAttempt(), info.GetStartedEventId(), info.GetRetryLastFailure())
		}
		if loseFailure && !retryAt.Equal(info.GetScheduledTime().AsTime()) {
			return fmt.Errorf("retry deadline changed after replay")
		}
		retryAt = info.GetScheduledTime().AsTime()
		return nil
	}); err != nil {
		return err
	}
	if !loseFailure && time.Now().Before(due) {
		return fmt.Errorf("early timeout before %v", due)
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: activityQueue, Identity: "recovery-worker"}
	if attempts == 2 {
		if err := replay("backoff", 6, 1); err != nil {
			return err
		}
		if retryAt.Before(retryBase.Add(delay)) || !time.Now().Before(retryAt) {
			return fmt.Errorf("retry outside backoff base=%v scheduled=%v", retryBase, retryAt)
		}
		if err := noBacklog(); err != nil {
			return err
		}
	}
	var committedCancel string
	storedDelivery := func() (string, error) {
		return chainSQL(ctx, activityQueue.Name, `SELECT 'tasks:' || to_jsonb(t)::text FROM tasks t WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0
            UNION ALL SELECT 'tasks_v2:' || to_jsonb(t)::text FROM tasks_v2 t WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0;`)
	}
	var delivery string
	checkDelivery := func() error {
		current, err := storedDelivery()
		if err != nil || (current != "" && current != delivery) {
			return fmt.Errorf("unexpected new Matching task after pickup: %v", err)
		}
		fmt.Printf("lost failure run=%s original Matching row retained=%t new=0\n", run.GetRunID(), current != "")
		return nil
	}
	if cancelRetry {
		if err := workflow.signal(ctx, run.GetRunID(), "cancel-retry"); err != nil {
			return err
		}
		cancelTask, err := workflow.poll(ctx, run.GetRunID())
		if err != nil || cancelTask.GetStartedEventId() != 8 {
			return fmt.Errorf("cancel workflow task: %v", err)
		}
		response, err := api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, Identity: "cancel-worker", TaskToken: cancelTask.TaskToken,
			Commands: []*command.Command{{
				CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
				Attributes:  &command.Command_RequestCancelActivityTaskCommandAttributes{RequestCancelActivityTaskCommandAttributes: &command.RequestCancelActivityTaskCommandAttributes{ScheduledEventId: 5}},
			}},
		})
		if err != nil || response == nil || len(response.ActivityTasks) != 0 {
			return fmt.Errorf("cancel retry grants=%d: %v", len(response.GetActivityTasks()), err)
		}
		committedCancel, err = snapshot(13, 0)
		if err != nil || committedCancel == "" {
			return fmt.Errorf("missing committed cancellation: %v", err)
		}
		if err := replay("canceled", 13, 0); err != nil {
			return err
		}
		if err := noBacklog(); err != nil {
			return err
		}
		if err := takeover(replacement, owner, 13, 0, committedCancel, retryAt); err != nil {
			return err
		}
		if err := replay("recovered-cancel", 13, 0); err != nil {
			return err
		}
		if err := noBacklog(); err != nil {
			return err
		}
		if !time.Now().Before(retryAt) {
			return fmt.Errorf("recovered cancellation replay missed retry deadline %v", retryAt)
		}
	} else if attempts == 2 {
		if err := wantStoredTask(ctx, activityQueue.Name); err != nil {
			return err
		}
		if loseFailure {
			delivery, err = storedDelivery()
			if err != nil || delivery == "" || strings.Contains(delivery, "\n") {
				return fmt.Errorf("expected one durable Matching task before pickup: %v", err)
			}
		}
		pickup, stop := context.WithTimeout(ctx, 15*time.Second)
		retry, err := api.PollActivityTaskQueue(pickup, poll)
		stop()
		if err != nil || retry.GetAttempt() != 2 || retry.GetActivityId() != id || retry.GetWorkflowExecution().GetRunId() != run.GetRunID() || retry.GetStartedTime().AsTime().Before(retryAt) || !proto.Equal(retry.GetInput(), input) {
			return fmt.Errorf("invalid recovery delivery attempt=%d: %v", retry.GetAttempt(), err)
		}
		stored, err := read()
		if err != nil || stored.GetAttempt() != 2 || stored.GetStartedEventId() != common.TransientEventID || !proto.Equal(stored.GetRetryLastFailure(), want) {
			return fmt.Errorf("recovery not persisted: %v", err)
		}
		if loseFailure {
			token, err := tasktoken.NewSerializer().Deserialize(retry.TaskToken)
			if err != nil || token.GetRunId() != run.GetRunID() || token.GetScheduledEventId() != 5 || token.GetAttempt() != 2 || token.GetClock() == nil || !proto.Equal(token.Clock, stored.StartedClock) {
				return fmt.Errorf("retry token does not match durable start: %v", err)
			}
			if err := rejectFailure("started", 6, 1); err != nil {
				return err
			}
		}
		finish := &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, Identity: poll.Identity, TaskToken: retry.TaskToken, Result: input}
		if _, err := api.RespondActivityTaskCompleted(ctx, finish); err != nil {
			return err
		}
		if _, err := api.RespondActivityTaskCompleted(ctx, finish); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "invalid activityID or activity already timed out or invoking workflow is completed" {
			return fmt.Errorf("duplicate recovery: %v", err)
		}
	}
	if loseFailure {
		if err := rejectFailure("resolved", 9, 0); err != nil {
			return err
		}
		if err := checkDelivery(); err != nil {
			return err
		}
	}
	if !cancelRetry {
		if err := replay("resolved", 9, 0); err != nil {
			return err
		}
	}
	quiet, cancel := context.WithTimeout(ctx, timeout+24*time.Second)
	quietFor := timeout + time.Second
	if cancelRetry {
		quietFor = max(quietFor, time.Until(retryAt.Add(8*time.Second)))
	}
	timer := time.AfterFunc(quietFor, cancel)
	defer timer.Stop()
	defer cancel()
	extra, err := api.PollActivityTaskQueue(quiet, poll)
	if ctx.Err() != nil || quiet.Err() != context.Canceled || status.Code(err) != codes.Canceled || extra != nil {
		return fmt.Errorf("unexpected recovery poll: %v", err)
	}
	if info, err := read(); err != nil || info != nil {
		return fmt.Errorf("pending after resolution attempt=%d: %v", info.GetAttempt(), err)
	}
	if loseFailure {
		if err := checkDelivery(); err != nil {
			return err
		}
	}
	if cancelRetry {
		if time.Now().Before(retryAt.Add(7 * time.Second)) {
			return fmt.Errorf("negative poll ended too early for %v", retryAt)
		}
		if err := noBacklog(); err != nil {
			return err
		}
		if err := replay("past-retry", 13, 0); err != nil {
			return err
		}
		if current, err := snapshot(13, 0); err != nil || current != committedCancel {
			return fmt.Errorf("committed cancellation changed past retry: %v", err)
		}
	}
	if err := workflow.completeTask(ctx, run.GetRunID(), true); err != nil {
		return err
	}
	events, err := workflow.history(ctx, run.GetRunID())
	if cancelRetry {
		if err != nil || len(events) != 15 || events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != id || events[5].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "cancel-retry" || events[8].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 8 || events[11].GetWorkflowTaskScheduledEventAttributes() == nil || events[14].GetWorkflowExecutionCompletedEventAttributes() == nil {
			return fmt.Errorf("unexpected canceled history length=%d: %v", len(events), err)
		}
		requested := &historypb.ActivityTaskCancelRequestedEventAttributes{ScheduledEventId: 5, WorkflowTaskCompletedEventId: 9}
		canceled := &historypb.ActivityTaskCanceledEventAttributes{ScheduledEventId: 5, LatestCancelRequestedEventId: 10, Identity: "cancel-worker", Details: payloads.EncodeString("ACTIVITY_ID_NOT_STARTED")}
		if !proto.Equal(events[9].GetActivityTaskCancelRequestedEventAttributes(), requested) || !proto.Equal(events[10].GetActivityTaskCanceledEventAttributes(), canceled) || !events[10].EventTime.AsTime().Before(retryAt) {
			return fmt.Errorf("unexpected cancellation %v %v", events[9], events[10])
		}
		for _, event := range events {
			switch event.EventType {
			case enums.EVENT_TYPE_ACTIVITY_TASK_STARTED, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED, enums.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
				return fmt.Errorf("unexpected activity event %v", event)
			case enums.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
				if event.EventId != 11 {
					return fmt.Errorf("extra cancellation %v", event)
				}
			}
		}
		fmt.Printf("lost eager canceled run=%s %s->%s->%s canceled=%s retry=%s events=15 Matching=0 SQL unchanged quiet=%s\n", run.GetRunID(), owner, replacement, owner, events[10].EventTime.AsTime(), retryAt, quietFor)
		return nil
	}
	if err != nil || len(events) != 11 || events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != id || events[7].GetWorkflowTaskScheduledEventAttributes() == nil || events[10].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("unexpected history length=%d: %v", len(events), err)
	}
	started := events[5].GetActivityTaskStartedEventAttributes()
	if started.GetScheduledEventId() != 5 || started.GetAttempt() != attempts {
		return fmt.Errorf("unexpected final start %v", started)
	}
	if attempts == 2 {
		completed := events[6].GetActivityTaskCompletedEventAttributes()
		if !proto.Equal(started.LastFailure, want) || completed.GetScheduledEventId() != 5 || completed.GetStartedEventId() != 6 || !proto.Equal(completed.GetResult(), input) {
			return fmt.Errorf("incorrect recovered history %v %v", started, completed)
		}
	} else {
		terminal := &historypb.ActivityTaskTimedOutEventAttributes{ScheduledEventId: 5, StartedEventId: 6, Failure: want, RetryState: enums.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED}
		if started.LastFailure != nil || !proto.Equal(events[6].GetActivityTaskTimedOutEventAttributes(), terminal) || events[6].EventTime.AsTime().Before(due) {
			return fmt.Errorf("unexpected terminal timeout %v", events[6])
		}
	}
	if loseFailure {
		fmt.Printf("lost failure run=%s %s->%s sent=%s retry=%s deliveredAttempt=2 schedule=5 start=6 completion=7 events=11 quiet=26s\n", run.GetRunID(), owner, replacement, retryBase, retryAt)
	} else {
		fmt.Printf("lost eager run=%s grant=1 dropped due=%s retry=%s finalAttempt=%d terminal=%s events=11 quiet=%s\n", run.GetRunID(), due, retryAt, attempts, events[6].EventType, timeout+time.Second)
	}
	return nil
}
