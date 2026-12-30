package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"sort"
	"strings"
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
	backoff     time.Duration
	run         *commonpb.WorkflowExecution
	together    int // activities of the workflow
	queue       *tq.TaskQueue
	first, last *wf.PollActivityTaskQueueResponse
	lastVersion int64
	beat        *commonpb.Payloads
	stamp       int32
	renewed     bool // whether the latest retry incremented the stamp
}

// activityMatchingStart polls retried activities in both clusters across a failover and back.
//
// The second attempt of "moved" waits in Matching of the first owner when the namespace
// fails over, and its third attempt in Matching of the second owner when it fails back. The
// moves come long after these attempts were due, when the inactive cluster looks at its timer
// only rarely: it must dispatch the attempt as soon as it becomes active. The backoff of
// "waiting" ends after the failover, and its second attempt outlasts the failback. That attempt
// starts before its backoff ends, in Go as well: see dispatches. "returning" is the same for the
// failback: the second owner schedules it, and its backoff ends after the failback.
//
// system.enableActivityRetryStampIncrement prevents the early starts. ACTIVITY_RETRY_STAMP tells
// where it is set: "increment" is both clusters, "active" or "standby" only that one. The cluster
// that handles the failure of an attempt decides, and the other one copies the stamp.
func activityMatchingStart(ctx context.Context, active, standby *restoreCluster, name, ns string, clients []hs.HistoryServiceClient, read func(context.Context, int, *commonpb.WorkflowExecution) (*pb.WorkflowMutableState, error)) error {
	cells := []*restoreCluster{active, standby}
	stamps := os.Getenv("ACTIVITY_RETRY_STAMP")
	switch stamps {
	case "", "default", "increment", "active", "standby":
	default:
		return fmt.Errorf("unknown ACTIVITY_RETRY_STAMP: %q", stamps)
	}
	// Starts a workflow that schedules the activities.
	start := func(cell int, activities ...*retriedActivity) error {
		client := cells[cell].workflow
		r := smokeStartRequest(name)
		r.WorkflowExecutionTimeout = durationpb.New(30 * time.Minute)
		var run *wf.StartWorkflowExecutionResponse
		if err := awaitRestore(ctx, "started the workflow", func(ctx context.Context) (err error) {
			run, err = client.StartWorkflowExecution(ctx, r)
			return err
		}); err != nil {
			return err
		}
		ex := &commonpb.WorkflowExecution{WorkflowId: r.WorkflowId, RunId: run.RunId}
		task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: r.TaskQueue, Identity: r.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), ex) {
			return fmt.Errorf("workflow task: %v %v", task, err)
		}
		var commands []*cmd.Command
		for i, a := range activities {
			a.event, a.run, a.together = int64(5+i), ex, len(activities)
			a.queue = &tq.TaskQueue{Name: a.id + "-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
			commands = append(commands, &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{
				ScheduleActivityTaskCommandAttributes: &cmd.ScheduleActivityTaskCommandAttributes{
					ActivityId: a.id, ActivityType: &commonpb.ActivityType{Name: "retried"}, TaskQueue: a.queue, StartToCloseTimeout: durationpb.New(20 * time.Minute),
					RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(a.backoff), BackoffCoefficient: 1, MaximumAttempts: 5},
				},
			}})
		}
		_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Commands: commands})
		return err
	}
	moved := &retriedActivity{id: "moved", backoff: 2 * time.Second}
	waiting := &retriedActivity{id: "waiting", backoff: 150 * time.Second}
	returning := &retriedActivity{id: "returning", backoff: 150 * time.Second}
	both := []*retriedActivity{moved, waiting}
	if err := start(0, both...); err != nil {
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
	// The tasks after mark that Matching of a cluster has stored for an activity.
	type marks map[string]int64
	type queuedTask struct {
		*pb.AllocatedTaskInfo
		partition string
	}
	rows := func(cell int, a *retriedActivity, mark marks) (tasks []queuedTask, err error) {
		out, err := (&workerCluster{restoreCluster: cells[cell]}).sql(ctx, fmt.Sprintf("SELECT encode(task_queue_id, 'hex') || ':' || encode(data, 'hex') FROM tasks WHERE position(convert_to('%s', 'UTF8') IN task_queue_id) > 0 ORDER BY task_id", a.queue.Name))
		if err != nil {
			return nil, err
		}
		for _, row := range strings.Fields(out) {
			partition, payload, ok := strings.Cut(row, ":")
			if !ok {
				return nil, fmt.Errorf("missing partition for %s", a.id)
			}
			data, err := hex.DecodeString(payload)
			if err != nil {
				return nil, err
			}
			task := &pb.AllocatedTaskInfo{}
			if err := proto.Unmarshal(data, task); err != nil {
				return nil, err
			}
			if task.GetData().GetScheduledEventId() != a.event {
				return nil, fmt.Errorf("unexpected task of %s: %v", a.id, task)
			}
			if task.TaskId > mark[partition] {
				tasks = append(tasks, queuedTask{task, partition})
			}
		}
		sort.SliceStable(tasks, func(left, right int) bool {
			return tasks[left].GetData().GetCreateTime().AsTime().Before(tasks[right].GetData().GetCreateTime().AsTime())
		})
		return tasks, nil
	}
	latest := func(tasks []queuedTask) marks {
		result := marks{}
		for _, task := range tasks {
			result[task.partition] = max(result[task.partition], task.TaskId)
		}
		return result
	}
	stored := func(cell int, a *retriedActivity) (marks, error) {
		tasks, err := rows(cell, a, nil)
		return latest(tasks), err
	}
	newer := func(cell int, a *retriedActivity, mark marks) (tasks []queuedTask, err error) {
		err = awaitRestoreFor(ctx, 3*time.Minute, fmt.Sprintf("Matching of %s stored %s", cells[cell].name, a.id), func(context.Context) error {
			tasks, err = rows(cell, a, mark)
			if err == nil && len(tasks) == 0 {
				err = fmt.Errorf("no task after %v", mark)
			}
			return err
		})
		return tasks, err
	}
	// Waits until a cluster has an attempt.
	settled := func(cell int, a *retriedActivity, attempt int32, started bool, version int64) (info *pb.ActivityInfo, err error) {
		err = awaitRestore(ctx, fmt.Sprintf("%s persisted %s attempt=%d started=%t version=%d", cells[cell].name, a.id, attempt, started, version), func(ctx context.Context) error {
			s, err := read(ctx, cell, a.run)
			info = s.GetActivityInfos()[a.event]
			if err != nil || s.GetNextEventId() != int64(5+a.together) || len(s.GetActivityInfos()) != a.together || info.GetAttempt() != attempt || info.GetVersion() != version || info.GetStamp() != a.stamp ||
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
		before, err := read(ctx, cell, a.run)
		if err != nil {
			return err
		}
		old := before.GetActivityInfos()[a.event]
		asked := time.Now()
		got, err := poll(cell, a, 75*time.Second)
		if err != nil {
			return err
		}
		if got.GetActivityId() != a.id || got.GetAttempt() != attempt || !proto.Equal(got.GetWorkflowExecution(), a.run) || !proto.Equal(got.GetHeartbeatDetails(), a.beat) {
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
		late := got.GetStartedTime().AsTime().Sub(due)
		fmt.Printf("%s took %s attempt=%d version=%d after polling %v, %v after it was due\n", cells[cell].name, a.id, attempt, version, time.Since(asked), late)
		if late < 0 {
			if a.renewed {
				return fmt.Errorf("%s started %s %v too early", cells[cell].name, a.id, -late)
			}
			fmt.Printf("early start: %s began %s attempt=%d %v before its backoff ended\n", cells[cell].name, a.id, attempt, -late)
		}
		if attempt == 1 {
			a.first = got
		}
		a.last = got
		a.lastVersion = version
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
		a.renewed = stamps == "increment" || stamps == cells[cell].name
		if a.renewed {
			a.stamp++
		}
		fmt.Printf("%s failed %s attempt=%d, stamp now %d\n", cells[cell].name, a.id, attempt, a.stamp)
		return err
	}
	// Moves the namespace and waits until both History services know.
	shard := func(id string) uint32 { return farm.Fingerprint32([]byte(ns+"_"+id)) % 4 }
	missing := uuid.NewString()
	for shard(missing) != shard(moved.run.WorkflowId) {
		missing = uuid.NewString()
	}
	var moving time.Time
	move := func(owner int, version int64) error {
		moving = time.Now()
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
		// Matching refreshes its namespaces every second and does not tell when. Until then a poll
		// of the old owner reaches History, which rejects it, and Matching stores the task again.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
			return nil
		}
	}
	// Moves the namespace long after an attempt was due, and measures until Matching of the new
	// owner created its task. The time includes the refresh of the namespaces, every second.
	overdue := func(owner int, a *retriedActivity, attempt int32, due time.Time, version int64) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(due.Add(90 * time.Second))):
		}
		mark, err := stored(owner, a)
		if err != nil {
			return err
		}
		if attempt == 2 && len(mark) != 0 {
			return fmt.Errorf("the inactive cluster dispatched tasks %v", mark)
		}
		if err := move(owner, version); err != nil {
			return err
		}
		tasks, err := newer(owner, a, mark)
		if err != nil {
			return err
		}
		created := tasks[0].GetData().GetCreateTime().AsTime()
		took := created.Sub(moving)
		fmt.Printf("overdue: %s dispatched %s attempt=%d %v after the move to version %d, %v after it was due\n", cells[owner].name, a.id, attempt, took, version, created.Sub(due))
		if took < 0 || took > 10*time.Second {
			return fmt.Errorf("an overdue attempt was dispatched %v after the namespace moved", took)
		}
		return nil
	}
	// Checks when Matching got each task of the second attempts. More than one, or one before the
	// end of the backoff, comes from the first attempt: its transfer task waited in the inactive
	// cluster. If the retry incremented the stamp, that task is obsolete and only the timer is left.
	dispatches := func(cell int, a *retriedActivity, due time.Time) error {
		tasks, err := newer(cell, a, nil)
		if err != nil {
			return err
		}
		for _, task := range tasks {
			created := task.GetData().GetCreateTime().AsTime()
			fmt.Printf("task %d of %s on %s: %v after the move, %v after it was due\n", task.TaskId, a.id, cells[cell].name, created.Sub(moving), created.Sub(due))
		}
		first := tasks[0].GetData().GetCreateTime().AsTime()
		for _, task := range tasks {
			if task.GetData().GetStamp() != a.stamp {
				return fmt.Errorf("task of %s has stamp %d", a.id, task.GetData().GetStamp())
			}
		}
		if a.renewed {
			if len(tasks) != 1 || first.Before(due) {
				return fmt.Errorf("%d tasks of %s, the first %v after it was due", len(tasks), a.id, first.Sub(due))
			}
			return nil
		}
		if a != moved && !first.Before(due) {
			return fmt.Errorf("the transfer task of %s did not survive until the failover", a.id)
		}
		return nil
	}
	// Polls the cluster that lost the namespace while its Matching still has an unstarted attempt.
	keeps := func(cell int, a *retriedActivity, attempt int32, version int64, mark marks) error {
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
		fmt.Printf("%s kept %s attempt=%d, newest tasks %v after %v\n", cells[cell].name, a.id, attempt, after, mark)
		if !maps.Equal(after, mark) {
			return fmt.Errorf("Matching of %s stored %s again while inactive", cells[cell].name, a.id)
		}
		for i := range cells {
			s, err := read(ctx, i, a.run)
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
		fmt.Printf("%s left %s attempt=%d alone, newest tasks %v after %v\n", cells[cell].name, a.id, attempt, after, before)
		for partition, id := range after {
			if id > before[partition] {
				return fmt.Errorf("Matching of %s kept a task that %s does not need", cells[cell].name, a.id)
			}
		}
		return nil
	}

	// The inactive cluster looks at the transfer tasks of the first attempts as soon as it has
	// them, and again after 2.4 to 3 seconds. A transfer task that finds its activity started
	// goes away; one that finds it unstarted, in any attempt, stays until the namespace moves. So
	// let it look once before the attempts start, and let them fail before it looks again.
	first := func(owner int, version int64, activities ...*retriedActivity) error {
		for _, a := range activities {
			if _, err := settled(1-owner, a, 1, false, version); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
		for _, a := range activities {
			if err := take(owner, a, 1, version); err != nil {
				return err
			}
		}
		return nil
	}
	if err := first(0, 1, both...); err != nil {
		return err
	}
	mark, err := stored(0, moved)
	if err != nil {
		return err
	}
	for _, a := range both {
		if err := fail(0, a); err != nil {
			return err
		}
	}
	tasks, err := newer(0, moved, mark)
	if err != nil {
		return err
	}
	maps.Copy(mark, latest(tasks))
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

	if err := overdue(1, moved, 2, due[moved], 2); err != nil {
		return err
	}
	if ahead := time.Until(due[waiting]); ahead <= 0 {
		return fmt.Errorf("the backoff ended %v before the failover", -ahead)
	}
	if err := keeps(0, moved, 2, 1, mark); err != nil {
		return err
	}
	for _, a := range both {
		if err := dispatches(1, a, due[a]); err != nil {
			return err
		}
		if err := take(1, a, 2, 2); err != nil {
			return err
		}
		if err := idle(0, a, 2, 2); err != nil {
			return err
		}
	}

	if err := start(1, returning); err != nil {
		return err
	}
	if err := first(1, 2, returning); err != nil {
		return err
	}
	if err := fail(1, returning); err != nil {
		return err
	}
	for cell := range cells {
		info, err := settled(cell, returning, 2, false, 2)
		if err != nil {
			return err
		}
		due[returning] = info.ScheduledTime.AsTime()
	}

	if mark, err = stored(1, moved); err != nil {
		return err
	}
	second := moved.last
	if err := fail(1, moved); err != nil {
		return err
	}
	if tasks, err = newer(1, moved, mark); err != nil {
		return err
	}
	for cell := range cells {
		info, err := settled(cell, moved, 3, false, 2)
		if err != nil {
			return err
		}
		due[moved] = info.ScheduledTime.AsTime()
	}
	if err := overdue(0, moved, 3, due[moved], 11); err != nil {
		return err
	}
	if ahead := time.Until(due[returning]); ahead <= 0 {
		return fmt.Errorf("the backoff ended %v before the failback", -ahead)
	}
	maps.Copy(mark, latest(tasks))
	if err := keeps(1, moved, 3, 2, mark); err != nil {
		return err
	}
	if err := take(0, moved, 3, 11); err != nil {
		return err
	}
	if err := idle(1, moved, 3, 11); err != nil {
		return err
	}
	if err := dispatches(0, returning, due[returning]); err != nil {
		return err
	}
	if err := take(0, returning, 2, 11); err != nil {
		return err
	}
	if err := idle(1, returning, 2, 11); err != nil {
		return err
	}

	complete := func(token []byte, a *retriedActivity) error {
		_, err := active.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: token, Identity: a.id, Result: a.beat})
		return err
	}
	for _, stale := range []*wf.PollActivityTaskQueueResponse{moved.first, second, waiting.first, returning.first} {
		details := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("superseded")}}}
		_, err := active.workflow.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{
			Namespace: name, TaskToken: stale.TaskToken, Identity: "stale-worker", Details: details,
		})
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("stale heartbeat %s attempt %d: %v", stale.ActivityId, stale.Attempt, err)
		}
		_, err = active.workflow.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{
			Namespace: name, TaskToken: stale.TaskToken, Identity: "stale-worker", LastHeartbeatDetails: details,
			Failure: &failure.Failure{Message: "superseded", FailureInfo: &failure.Failure_ApplicationFailureInfo{
				ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "temporary"},
			}},
		})
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("stale failure %s attempt %d: %v", stale.ActivityId, stale.Attempt, err)
		}
		if _, err := active.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
			Namespace: name, TaskToken: stale.TaskToken, Identity: "stale-worker", Result: details,
		}); status.Code(err) != codes.NotFound {
			return fmt.Errorf("stale completion %s attempt %d: %v", stale.ActivityId, stale.Attempt, err)
		}
	}
	all := []*retriedActivity{moved, waiting, returning}
	for _, a := range all {
		for cell := range cells {
			if _, err := settled(cell, a, a.last.Attempt, true, a.lastVersion); err != nil {
				return err
			}
		}
	}
	for _, a := range all {
		if err := complete(a.last.TaskToken, a); err != nil {
			return fmt.Errorf("complete %s: %w", a.id, err)
		}
		if err := complete(a.last.TaskToken, a); status.Code(err) != codes.NotFound {
			return fmt.Errorf("completed %s twice: %w", a.id, err)
		}
	}
	for _, cell := range cells {
		for _, a := range all {
			if err := awaitRestore(ctx, fmt.Sprintf("%s has one start and completion of %s", cell.name, a.id), func(ctx context.Context) error {
				h, err := cell.workflow.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: a.run})
				if err != nil {
					return err
				}
				starts, completed := 0, 0
				for _, event := range h.GetHistory().GetEvents() {
					if s := event.GetActivityTaskStartedEventAttributes(); s.GetScheduledEventId() == a.event {
						if s.Attempt != a.last.Attempt {
							return fmt.Errorf("started attempt %d", s.Attempt)
						}
						starts++
					}
					if c := event.GetActivityTaskCompletedEventAttributes(); c.GetScheduledEventId() == a.event {
						if event.Version != 11 {
							return fmt.Errorf("completed with version %d", event.Version)
						}
						completed++
					}
				}
				if starts != 1 || completed != 1 {
					return fmt.Errorf("unexpected history %v", h)
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	for cell := range cells {
		for _, a := range all {
			if got, err := poll(cell, a, 4*time.Second); err != nil || got != nil {
				return fmt.Errorf("%s delivered %s after its completion: %v %w", cells[cell].name, a.id, got, err)
			}
		}
	}
	fmt.Println("verified retried attempts through Matching across failover and failback")
	return nil
}
