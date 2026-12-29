package main

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	rep "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type retriedActivity struct {
	id          string
	event       int64
	queue       *tq.TaskQueue
	first, last *wf.PollActivityTaskQueueResponse
	beat        *commonpb.Payloads
}

// activityMatchingStart polls retried activities in both clusters across a failover and back.
//
// The second attempt of "moved" waits in Matching of the first owner when the namespace
// fails over, and its third attempt in Matching of the second owner when it fails back. The
// failover comes long after the second attempt was due, when the inactive cluster looks at its
// timer only rarely: it must dispatch the attempt as soon as it becomes active. The backoff of
// "waiting" ends after the failover, and its second attempt outlasts the failback.
func activityMatchingStart(ctx context.Context, active, standby *restoreCluster, name, ns string, clients []hs.HistoryServiceClient, read func(context.Context, int, *commonpb.WorkflowExecution) (*pb.WorkflowMutableState, error)) error {
	cells := []*restoreCluster{active, standby}
	r := smokeStartRequest(name)
	r.WorkflowExecutionTimeout = durationpb.New(30 * time.Minute)
	var run *wf.StartWorkflowExecutionResponse
	if err := awaitRestore(ctx, "started the workflow", func(ctx context.Context) (err error) {
		run, err = active.workflow.StartWorkflowExecution(ctx, r)
		return err
	}); err != nil {
		return err
	}
	ex := &commonpb.WorkflowExecution{WorkflowId: r.WorkflowId, RunId: run.RunId}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: r.TaskQueue, Identity: r.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), ex) {
		return fmt.Errorf("workflow task: %v %v", task, err)
	}
	const next = 7
	moved := &retriedActivity{id: "moved", event: 5}
	waiting := &retriedActivity{id: "waiting", event: 6}
	both := []*retriedActivity{moved, waiting}
	var commands []*cmd.Command
	for _, a := range both {
		a.queue = &tq.TaskQueue{Name: a.id + "-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
		backoff := 2 * time.Second
		if a == waiting {
			backoff = 150 * time.Second
		}
		commands = append(commands, &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &cmd.ScheduleActivityTaskCommandAttributes{
				ActivityId: a.id, ActivityType: &commonpb.ActivityType{Name: "retried"}, TaskQueue: a.queue, StartToCloseTimeout: durationpb.New(20 * time.Minute),
				RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(backoff), BackoffCoefficient: 1, MaximumAttempts: 5},
			},
		}})
	}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Commands: commands}); err != nil {
		return err
	}

	// Polls until there is a task or the time is over.
	poll := func(cell int, a *retriedActivity, wait time.Duration) (*wf.PollActivityTaskQueueResponse, error) {
		until := time.Now().Add(wait)
		for time.Until(until) > 0 {
			// Frontend answers an empty poll a second before its deadline.
			short, cancel := context.WithDeadline(ctx, until.Add(3*time.Second))
			task, err := cells[cell].workflow.PollActivityTaskQueue(short, &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: a.queue, Identity: "worker-" + cells[cell].name})
			cancel()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if code := status.Code(err); err != nil && code != codes.DeadlineExceeded && code != codes.Canceled {
				return nil, fmt.Errorf("poll %s on %s: %w", a.id, cells[cell].name, err)
			}
			if err == nil && len(task.GetTaskToken()) != 0 {
				return task, nil
			}
		}
		return nil, nil
	}
	// The newest task that Matching of a cluster has stored for an activity. Matching of an
	// inactive cluster answers polls only with queries: it neither starts nor stores a task.
	stored := func(cell int, a *retriedActivity) (int64, error) {
		row, err := (&workerCluster{restoreCluster: cells[cell]}).sql(ctx, fmt.Sprintf("SELECT coalesce(max(task_id), 0) FROM tasks WHERE position(convert_to('%s', 'UTF8') IN task_queue_id) > 0", a.queue.Name))
		if err != nil {
			return 0, err
		}
		return strconv.ParseInt(row, 10, 64)
	}
	newer := func(cell int, a *retriedActivity, mark int64) (id int64, err error) {
		err = awaitRestore(ctx, fmt.Sprintf("Matching of %s stored %s", cells[cell].name, a.id), func(context.Context) error {
			id, err = stored(cell, a)
			if err == nil && id <= mark {
				err = fmt.Errorf("newest task is %d", id)
			}
			return err
		})
		return id, err
	}
	// Waits until a cluster has an attempt.
	settled := func(cell int, a *retriedActivity, attempt int32, started bool, version int64) (info *pb.ActivityInfo, err error) {
		err = awaitRestore(ctx, fmt.Sprintf("%s persisted %s attempt=%d started=%t version=%d", cells[cell].name, a.id, attempt, started, version), func(ctx context.Context) error {
			s, err := read(ctx, cell, ex)
			info = s.GetActivityInfos()[a.event]
			if err != nil || s.GetNextEventId() != next || len(s.GetActivityInfos()) != 2 || info.GetAttempt() != attempt || info.GetVersion() != version ||
				(info.GetStartedEventId() != common.EmptyEventID) != started || !proto.Equal(info.GetLastHeartbeatDetails(), a.beat) {
				return fmt.Errorf("next=%d activity=%v: %w", s.GetNextEventId(), info, err)
			}
			if attempt > 1 && info.GetRetryLastFailure().GetMessage() != fmt.Sprintf("%s-%d", a.id, attempt-1) {
				return fmt.Errorf("last failure %v", info.GetRetryLastFailure())
			}
			return nil
		})
		return info, err
	}
	// Takes an attempt from Matching and checks it against what History stored.
	take := func(cell int, a *retriedActivity, attempt int32, version int64) error {
		before, err := read(ctx, cell, ex)
		if err != nil {
			return err
		}
		old := before.GetActivityInfos()[a.event]
		asked := time.Now()
		got, err := poll(cell, a, 75*time.Second)
		if err != nil {
			return err
		}
		if got.GetActivityId() != a.id || got.GetAttempt() != attempt || !proto.Equal(got.GetWorkflowExecution(), ex) || !proto.Equal(got.GetHeartbeatDetails(), a.beat) {
			return fmt.Errorf("%s attempt %d on %s: %v", a.id, attempt, cells[cell].name, got)
		}
		info, err := settled(cell, a, attempt, true, version)
		if err != nil {
			return err
		}
		if info.GetStartVersion() != version || info.GetRequestId() == "" || info.GetStartedIdentity() != "worker-"+cells[cell].name ||
			!proto.Equal(got.GetStartedTime(), info.GetStartedTime()) || !proto.Equal(got.GetCurrentAttemptScheduledTime(), old.GetScheduledTime()) {
			return fmt.Errorf("%s attempt %d stored %v, delivered %v", a.id, attempt, info, got)
		}
		due := old.GetScheduledTime().AsTime()
		fmt.Printf("%s took %s attempt=%d version=%d after polling %v, %v after it was due\n", cells[cell].name, a.id, attempt, version, time.Since(asked), got.GetStartedTime().AsTime().Sub(due))
		if attempt == 1 {
			a.first = got
		}
		a.last = got
		return nil
	}
	// Records a heartbeat and fails the attempt.
	fail := func(cell int, a *retriedActivity) error {
		attempt := a.last.Attempt
		a.beat = &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(fmt.Sprintf("%s-beat-%d", a.id, attempt))}}}
		if _, err := cells[cell].workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: a.last.TaskToken, Details: a.beat, Identity: "worker-" + cells[cell].name}); err != nil {
			return err
		}
		_, err := cells[cell].workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: a.last.TaskToken, Identity: "worker-" + cells[cell].name, Failure: &failure.Failure{
			Message: fmt.Sprintf("%s-%d", a.id, attempt), FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "temporary"}},
		}})
		return err
	}
	// Moves the namespace and waits until both History services know.
	shard := func(id string) uint32 { return farm.Fingerprint32([]byte(ns+"_"+id)) % 4 }
	missing := uuid.NewString()
	for shard(missing) != shard(ex.WorkflowId) {
		missing = uuid.NewString()
	}
	move := func(owner int, version int64) error {
		if _, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &rep.NamespaceReplicationConfig{ActiveClusterName: cells[owner].name}}); err != nil {
			return err
		}
		for i, cell := range cells {
			if err := awaitRestore(ctx, fmt.Sprintf("%s follows version %d", cell.name, version), func(ctx context.Context) error {
				d, err := cell.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
				if err != nil || d.GetFailoverVersion() != version || d.GetReplicationConfig().GetActiveClusterName() != cells[owner].name {
					return fmt.Errorf("namespace %v: %w", d, err)
				}
				// A signal to a missing workflow tells who owns the shard, and changes nothing.
				_, err = clients[i].SignalWorkflowExecution(ctx, &hs.SignalWorkflowExecutionRequest{NamespaceId: ns, SignalRequest: &wf.SignalWorkflowExecutionRequest{
					Namespace: name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: missing}, SignalName: "owner", RequestId: uuid.NewString(),
				}})
				if i == owner && status.Code(err) == codes.NotFound {
					return nil
				}
				want := serviceerror.ToStatus(serviceerror.NewNamespaceNotActive(name, cell.name, cells[owner].name)).Proto()
				if i != owner && proto.Equal(status.Convert(err).Proto(), want) {
					return nil
				}
				return fmt.Errorf("signal: %w", err)
			}); err != nil {
				return err
			}
		}
		return nil
	}
	// Polls the cluster that lost the namespace while its Matching still has an unstarted attempt.
	keeps := func(cell int, a *retriedActivity, attempt int32, version int64, mark int64) error {
		before, err := settled(cell, a, attempt, false, version)
		if err != nil {
			return err
		}
		if got, err := poll(cell, a, 6*time.Second); err != nil || got != nil {
			return fmt.Errorf("%s delivered %s while inactive: %v %w", cells[cell].name, a.id, got, err)
		}
		after, err := stored(cell, a)
		if err != nil {
			return err
		}
		fmt.Printf("%s kept %s attempt=%d, newest task %d after %d\n", cells[cell].name, a.id, attempt, after, mark)
		if after != mark {
			return fmt.Errorf("Matching of %s stored %s again while inactive", cells[cell].name, a.id)
		}
		for i := range cells {
			s, err := read(ctx, i, ex)
			if info := s.GetActivityInfos()[a.event]; err != nil || info.GetStartedEventId() != common.EmptyEventID || info.GetAttempt() != attempt || info.GetVersion() != version {
				return fmt.Errorf("a poll while inactive changed %v to %v on %s: %w", before, info, cells[i].name, err)
			}
			if info := s.GetActivityInfos()[a.event]; i == cell && !proto.Equal(before, info) {
				return fmt.Errorf("a poll while inactive changed %v to %v", before, info)
			}
		}
		return nil
	}
	// Polls the inactive cluster when it knows of the start elsewhere.
	idle := func(cell int, a *retriedActivity, attempt int32, version int64) error {
		if _, err := settled(cell, a, attempt, true, version); err != nil {
			return err
		}
		before, err := stored(cell, a)
		if err != nil {
			return err
		}
		if got, err := poll(cell, a, 5*time.Second); err != nil || got != nil {
			return fmt.Errorf("%s delivered %s twice: %v %w", cells[cell].name, a.id, got, err)
		}
		after, err := stored(cell, a)
		if err != nil {
			return err
		}
		fmt.Printf("%s left %s attempt=%d alone, newest task %d after %d\n", cells[cell].name, a.id, attempt, after, before)
		if after > before {
			return fmt.Errorf("Matching of %s kept a task that %s does not need", cells[cell].name, a.id)
		}
		return nil
	}

	for _, a := range both {
		if err := take(0, a, 1, 1); err != nil {
			return err
		}
	}
	mark, err := stored(0, moved)
	if err != nil {
		return err
	}
	if err := fail(0, moved); err != nil {
		return err
	}
	if mark, err = newer(0, moved, mark); err != nil {
		return err
	}
	if err := fail(0, waiting); err != nil {
		return err
	}
	due := map[*retriedActivity]time.Time{}
	for _, a := range both {
		var source *pb.ActivityInfo
		for cell := range cells {
			info, err := settled(cell, a, 2, false, 1)
			if err != nil {
				return err
			}
			if source == nil {
				source = info
			} else if !proto.Equal(source.ScheduledTime, info.ScheduledTime) || source.Stamp != info.Stamp {
				return fmt.Errorf("replicated %v as %v", source, info)
			}
		}
		due[a] = source.ScheduledTime.AsTime()
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(due[moved].Add(90 * time.Second))):
	}
	if early, err := stored(1, moved); err != nil || early != 0 {
		return fmt.Errorf("the inactive cluster dispatched task %d: %w", early, err)
	}
	if err := move(1, 2); err != nil {
		return err
	}
	promoted := time.Now()
	if _, err := newer(1, moved, 0); err != nil {
		return err
	}
	late := time.Since(promoted)
	fmt.Printf("standby dispatched moved attempt=2 %v after the failover\n", late)
	if late > 10*time.Second {
		return fmt.Errorf("an overdue attempt waited %v after the failover", late)
	}
	if ahead := time.Until(due[waiting]); ahead <= 0 {
		return fmt.Errorf("the backoff ended %v before the failover", -ahead)
	}
	if err := keeps(0, moved, 2, 1, mark); err != nil {
		return err
	}
	for _, a := range both {
		if err := take(1, a, 2, 2); err != nil {
			return err
		}
		if err := idle(0, a, 2, 2); err != nil {
			return err
		}
	}

	if mark, err = stored(1, moved); err != nil {
		return err
	}
	second := moved.last
	if err := fail(1, moved); err != nil {
		return err
	}
	if mark, err = newer(1, moved, mark); err != nil {
		return err
	}
	for cell := range cells {
		if _, err := settled(cell, moved, 3, false, 2); err != nil {
			return err
		}
	}
	if err := move(0, 11); err != nil {
		return err
	}
	if err := keeps(1, moved, 3, 2, mark); err != nil {
		return err
	}
	if err := take(0, moved, 3, 11); err != nil {
		return err
	}
	if err := idle(1, moved, 3, 11); err != nil {
		return err
	}

	complete := func(token []byte, a *retriedActivity) error {
		_, err := active.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: token, Identity: a.id, Result: a.beat})
		return err
	}
	for _, token := range [][]byte{moved.first.TaskToken, second.TaskToken, waiting.first.TaskToken} {
		if err := complete(token, moved); status.Code(err) != codes.NotFound {
			return fmt.Errorf("completed a superseded attempt: %w", err)
		}
	}
	for _, a := range both {
		if err := complete(a.last.TaskToken, a); err != nil {
			return fmt.Errorf("complete %s: %w", a.id, err)
		}
		if err := complete(a.last.TaskToken, a); status.Code(err) != codes.NotFound {
			return fmt.Errorf("completed %s twice: %w", a.id, err)
		}
	}
	for _, cell := range cells {
		if err := awaitRestore(ctx, cell.name+" has one start and completion of each activity", func(ctx context.Context) error {
			h, err := cell.workflow.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: ex})
			if err != nil {
				return err
			}
			attempts, starts, completed := map[int64]int32{}, 0, 0
			for _, event := range h.GetHistory().GetEvents() {
				if s := event.GetActivityTaskStartedEventAttributes(); s != nil {
					attempts[s.ScheduledEventId] = s.Attempt
					starts++
				}
				if c := event.GetActivityTaskCompletedEventAttributes(); c != nil {
					if event.Version != 11 {
						return fmt.Errorf("completed with version %d", event.Version)
					}
					completed++
				}
			}
			if starts != 2 || completed != 2 || attempts[moved.event] != 3 || attempts[waiting.event] != 2 {
				return fmt.Errorf("unexpected history %v", h)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	for cell := range cells {
		for _, a := range both {
			if got, err := poll(cell, a, 4*time.Second); err != nil || got != nil {
				return fmt.Errorf("%s delivered %s after its completion: %v %w", cells[cell].name, a.id, got, err)
			}
		}
	}
	fmt.Println("verified retried attempts through Matching across failover and failback")
	return nil
}
