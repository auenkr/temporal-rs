package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	rep "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	servererror "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// activityInactiveStart starts activities directly on the History service of both clusters
// before, during and after a failover, and again after failing back.
func activityInactiveStart(ctx context.Context, active, standby *restoreCluster, name, ns string, clients []hs.HistoryServiceClient, read func(context.Context, int, *commonpb.WorkflowExecution) (*pb.WorkflowMutableState, error)) error {
	cells := []*restoreCluster{active, standby}
	// The first three activities follow the first workflow task.
	const a, b, c, next = 5, 6, 7, 8
	begin := func(label string) (*wf.StartWorkflowExecutionRequest, *commonpb.WorkflowExecution, error) {
		r := smokeStartRequest(name)
		r.WorkflowExecutionTimeout = durationpb.New(30 * time.Minute)
		var run *wf.StartWorkflowExecutionResponse
		err := awaitRestore(ctx, "started the "+label+" workflow", func(ctx context.Context) (err error) {
			run, err = active.workflow.StartWorkflowExecution(ctx, r)
			return err
		})
		return r, &commonpb.WorkflowExecution{WorkflowId: r.WorkflowId, RunId: run.GetRunId()}, err
	}
	r, ex, err := begin("activity")
	if err != nil {
		return err
	}
	task, err := active.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: r.TaskQueue, Identity: r.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), ex) {
		return fmt.Errorf("workflow task: %v %v", task, err)
	}
	var commands []*cmd.Command
	for _, id := range []string{"a", "b", "c"} {
		commands = append(commands, &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &cmd.ScheduleActivityTaskCommandAttributes{
				ActivityId: id, ActivityType: &commonpb.ActivityType{Name: "inactive"}, TaskQueue: r.TaskQueue, StartToCloseTimeout: durationpb.New(20 * time.Minute),
			},
		}})
	}
	if _, err := active.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Commands: commands}); err != nil {
		return err
	}
	_, closed, err := begin("closed")
	if err != nil {
		return err
	}
	if _, err := active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: closed}); err != nil {
		return err
	}

	startIn := func(cell int, execution *commonpb.WorkflowExecution, event int64, request string, stamp int32) (*hs.RecordActivityTaskStartedResponse, error) {
		short, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		return clients[cell].RecordActivityTaskStarted(short, &hs.RecordActivityTaskStartedRequest{
			NamespaceId: ns, WorkflowExecution: execution, ScheduledEventId: event, RequestId: request, Stamp: stamp,
			PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: name, Identity: request, TaskQueue: r.TaskQueue},
		})
	}
	start := func(cell int, event int64, request string) (*hs.RecordActivityTaskStartedResponse, error) {
		return startIn(cell, ex, event, request, 0)
	}
	same := func(err, want error) error {
		got, expected := status.Convert(err).Proto(), serviceerror.ToStatus(want).Proto()
		if !proto.Equal(got, expected) {
			return fmt.Errorf("status %v, want %v", got, expected)
		}
		return nil
	}
	inactive := func(cell int) error {
		return serviceerror.NewNamespaceNotActive(name, cells[cell].name, cells[1-cell].name)
	}
	alreadyStarted := servererror.NewTaskAlreadyStarted("Activity")
	// Waits until a cluster has all activities, and exactly the given ones are started.
	settled := func(cell int, label string, started ...int64) error {
		return awaitRestore(ctx, cells[cell].name+" persisted "+label, func(ctx context.Context) error {
			s, err := read(ctx, cell, ex)
			if err != nil || s.GetNextEventId() != next || len(s.GetActivityInfos()) != 3 {
				return fmt.Errorf("next=%d activities=%v: %w", s.GetNextEventId(), s.GetActivityInfos(), err)
			}
			want := map[int64]bool{}
			for _, event := range started {
				want[event] = true
			}
			for event, ai := range s.GetActivityInfos() {
				if (ai.GetStartedEventId() != common.EmptyEventID) != want[event] || ai.GetAttempt() != 1 || ai.GetStamp() != 0 {
					return fmt.Errorf("unexpected activity %v", ai)
				}
			}
			return nil
		})
	}
	type attempt struct {
		name, request string
		event         int64
		stamp         int32
		want          error
	}
	// Rejected starts must not change what the cluster stored.
	reject := func(phase string, cell int, attempts ...attempt) error {
		before, err := read(ctx, cell, ex)
		if err != nil {
			return err
		}
		var failures []error
		for _, test := range append(attempts,
			attempt{"finished", "other", a - 1, 0, consts.ErrActivityTaskNotFound},
			attempt{"future", "other", next, 0, consts.ErrStaleState},
		) {
			_, got := startIn(cell, ex, test.event, test.request, test.stamp)
			err := same(got, test.want)
			fmt.Printf("%s %s %s matches=%t\n", phase, cells[cell].name, test.name, err == nil)
			if err != nil {
				failures = append(failures, fmt.Errorf("%s %s on %s: %w", phase, test.name, cells[cell].name, err))
			}
		}
		_, got := startIn(cell, closed, a, "other", 0)
		if err := same(got, consts.ErrWorkflowCompleted); err != nil {
			failures = append(failures, fmt.Errorf("%s closed workflow on %s: %w", phase, cells[cell].name, err))
		}
		after, err := read(ctx, cell, ex)
		if err != nil {
			return errors.Join(append(failures, err)...)
		}
		for event, ai := range before.GetActivityInfos() {
			if !proto.Equal(ai, after.GetActivityInfos()[event]) {
				failures = append(failures, fmt.Errorf("%s: a rejected start changed %v to %v", phase, ai, after.GetActivityInfos()[event]))
			}
		}
		if before.GetNextEventId() != after.GetNextEventId() {
			failures = append(failures, fmt.Errorf("%s: a rejected start added events", phase))
		}
		return errors.Join(failures...)
	}
	// A replay answers with what the first start stored.
	accept := func(cell int, event int64, request string, version int64) error {
		first, err := start(cell, event, request)
		if err != nil {
			return err
		}
		again, err := start(cell, event, request)
		if err != nil {
			return fmt.Errorf("replay: %w", err)
		}
		if first.GetStartedTime() == nil || first.GetClock() == nil || first.GetAttempt() != 1 || first.GetScheduledEvent().GetEventId() != event ||
			!proto.Equal(first.StartedTime, again.StartedTime) || !proto.Equal(first.Clock, again.Clock) || again.Attempt != 1 || !proto.Equal(first.ScheduledEvent, again.ScheduledEvent) {
			return fmt.Errorf("replay answered %v, was %v", again, first)
		}
		s, err := read(ctx, cell, ex)
		if ai := s.GetActivityInfos()[event]; err != nil || ai.GetRequestId() != request || ai.GetVersion() != version || ai.GetStartVersion() != version {
			return fmt.Errorf("stored activity %v, want version %d: %w", ai, version, err)
		}
		return nil
	}
	// Moves the namespace while the old owner answers replays of a start it accepted, and
	// the new owner is asked for a start that only it may accept.
	move := func(owner int, version int64, held int64, heldRequest string, pending int64, request string) error {
		old := 1 - owner
		sent := time.Now()
		if _, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, ReplicationConfig: &rep.NamespaceReplicationConfig{ActiveClusterName: cells[owner].name}}); err != nil {
			return err
		}
		// A workflow loaded just before the new owner learns of the failover passes the check of
		// the namespace, but not the one of its version at the end, which names the namespace ID.
		late := serviceerror.NewNamespaceNotActive(ns, cells[owner].name, cells[old].name)
		var left, taken time.Duration
		var asked time.Time
		probes, crossed := 0, 0
		for stable := 0; stable < 20; {
			if time.Since(sent) > 90*time.Second {
				return fmt.Errorf("failover to %s: left=%v taken=%v", cells[owner].name, left, taken)
			}
			// The old owner writes for each replay, so it is asked less often.
			if time.Since(asked) > 100*time.Millisecond {
				asked = time.Now()
				_, err := start(old, held, heldRequest)
				if err != nil {
					if e := same(err, inactive(old)); e != nil {
						return fmt.Errorf("old owner during failover: %w", e)
					}
					if left == 0 {
						left = time.Since(sent)
					}
				} else if left != 0 {
					return errors.New("the old owner accepted a start after rejecting one")
				}
			}
			_, err := start(owner, pending, request)
			probes++
			if err == nil {
				if taken == 0 {
					taken = time.Since(sent)
				}
			} else if taken != 0 {
				return fmt.Errorf("the new owner rejected a start after accepting one: %w", err)
			} else if same(err, late) == nil {
				crossed++
			} else if e := same(err, inactive(owner)); e != nil {
				return fmt.Errorf("new owner during failover: %w", e)
			}
			if taken == 0 {
				// Ask again at once, to meet the moment of the failover.
				continue
			}
			if left != 0 {
				stable++
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
		fmt.Printf("failover version=%d owner=%s old rejects after %v, new accepts after %v, probes=%d crossed=%d\n", version, cells[owner].name, left, taken, probes, crossed)
		for _, cell := range cells {
			if err := awaitRestore(ctx, fmt.Sprintf("%s observed version %d", cell.name, version), func(ctx context.Context) error {
				d, err := cell.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
				if err != nil || d.GetFailoverVersion() != version || d.GetReplicationConfig().GetActiveClusterName() != cells[owner].name {
					return fmt.Errorf("namespace %v: %w", d, err)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return accept(owner, pending, request, version)
	}

	first, second, third := "first-"+uuid.NewString(), "second-"+uuid.NewString(), "third-"+uuid.NewString()
	if err := accept(0, a, first, 1); err != nil {
		return fmt.Errorf("start on the first owner: %w", err)
	}
	for cell := range cells {
		if err := settled(cell, "the first start", a); err != nil {
			return err
		}
		if err := awaitRestore(ctx, cells[cell].name+" closed the other workflow", func(ctx context.Context) error {
			s, err := read(ctx, cell, closed)
			if err != nil || s.GetExecutionState().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_TERMINATED {
				return fmt.Errorf("state %v: %w", s.GetExecutionState(), err)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	obsolete := func(event int64, id string) attempt {
		return attempt{"obsolete", "other", event, 1, servererror.NewObsoleteMatchingTask("Activity task rejected; stamp has changed. Id: " + id + ",: type: inactive, current stamp: 0")}
	}
	// The request ID of a start is not replicated, so its replay is a duplicate elsewhere.
	if err := reject("before", 1,
		attempt{"valid", second, b, 0, inactive(1)},
		attempt{"started elsewhere", "other", a, 0, alreadyStarted},
		attempt{"replay elsewhere", first, a, 0, alreadyStarted},
		obsolete(b, "b"),
	); err != nil {
		return err
	}

	if err := move(1, 2, a, first, b, second); err != nil {
		return err
	}
	if err := settled(0, "the start of the new owner", a, b); err != nil {
		return err
	}
	if err := reject("failed over", 0,
		attempt{"valid", third, c, 0, inactive(0)},
		attempt{"replay", first, a, 0, inactive(0)},
		attempt{"started elsewhere", "other", b, 0, alreadyStarted},
		attempt{"replay elsewhere", second, b, 0, alreadyStarted},
		obsolete(c, "c"),
	); err != nil {
		return err
	}
	if err := reject("failed over", 1, attempt{"replay elsewhere", first, a, 0, alreadyStarted}, obsolete(c, "c")); err != nil {
		return err
	}

	if err := move(0, 11, b, second, c, third); err != nil {
		return err
	}
	if err := settled(1, "the start after failing back", a, b, c); err != nil {
		return err
	}
	if err := reject("failed back", 1,
		attempt{"replay", second, b, 0, inactive(1)},
		attempt{"started elsewhere", "other", c, 0, alreadyStarted},
		attempt{"replay elsewhere", third, c, 0, alreadyStarted},
	); err != nil {
		return err
	}
	if err := accept(0, a, first, 1); err != nil {
		return fmt.Errorf("replay of the first start after failing back: %w", err)
	}
	if err := reject("failed back", 0, attempt{"replay elsewhere", second, b, 0, alreadyStarted}); err != nil {
		return err
	}
	for cell := range cells {
		if err := settled(cell, "all starts once", a, b, c); err != nil {
			return err
		}
	}
	fmt.Println("verified activity starts across failover and failback")
	return nil
}
