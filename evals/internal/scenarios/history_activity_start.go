package scenarios

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	servererror "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type startResult struct {
	id       string
	response *history.RecordActivityTaskStartedResponse
	err      error
}

var HistoryActivityStart = Scenario{Name: "history_activity_start", Once: true, Run: func(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	queue := "start-race-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "start-race")
	if err != nil {
		return err
	}
	workflow := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID()}
	if err := workflow.scheduleByIDActivity(ctx); err != nil {
		return err
	}
	events, err := workflow.history(ctx, workflow.runID)
	if err != nil {
		return err
	}
	if len(events) != 5 || events[4].GetActivityTaskScheduledEventAttributes().GetActivityId() != "a" {
		return fmt.Errorf("expected one unpolled activity: %v", events)
	}
	scheduled := events[4].GetEventId()
	var winner startResult
	for _, takeover := range []bool{false, true} {
		if takeover {
			if err := workflow.swapHistory(ctx, cluster.Go); err != nil {
				return err
			}
		}
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		service := history.NewHistoryServiceClient(conn)
		start := func(id string, event int64, stamp int32) startResult {
			response, err := service.RecordActivityTaskStarted(ctx, &history.RecordActivityTaskStartedRequest{
				NamespaceId: workflow.namespaceID, WorkflowExecution: workflow.execution(workflow.runID),
				ScheduledEventId: event, RequestId: id, Stamp: stamp,
				PollRequest: &ws.PollActivityTaskQueueRequest{Namespace: env.Namespace, Identity: "worker-" + id, TaskQueue: &taskqueuepb.TaskQueue{Name: queue}},
			})
			return startResult{id: id, response: response, err: err}
		}
		if err := terminalStatus(start("old", scheduled-1, 0).err, consts.ErrActivityTaskNotFound); err != nil {
			return fmt.Errorf("old event: %w", err)
		}
		if err := terminalStatus(start("future", scheduled+1, 0).err, consts.ErrStaleState); err != nil {
			return fmt.Errorf("future event: %w", err)
		}
		if !takeover {
			obsolete := servererror.NewObsoleteMatchingTask("Activity task rejected; stamp has changed. Id: a,: type: activity, current stamp: 0")
			if err := terminalStatus(start("obsolete", scheduled, 1).err, obsolete); err != nil {
				return fmt.Errorf("obsolete stamp: %w", err)
			}
			gate := make(chan struct{})
			ready := make(chan struct{}, 2)
			results := make(chan startResult, 2)
			for _, id := range []string{uuid.NewString(), uuid.NewString()} {
				go func() {
					ready <- struct{}{}
					<-gate
					results <- start(id, scheduled, 0)
				}()
			}
			<-ready
			<-ready
			close(gate)
			first, second := <-results, <-results
			if first.err != nil {
				first, second = second, first
			}
			if first.err != nil {
				return fmt.Errorf("neither start won: %v / %v", first.err, second.err)
			}
			if err := terminalStatus(second.err, servererror.NewTaskAlreadyStarted("Activity")); err != nil {
				return fmt.Errorf("racing request: %w", err)
			}
			winner = first
		}
		initial := winner.response
		if !proto.Equal(initial.GetScheduledEvent(), events[4]) {
			return fmt.Errorf("scheduled event mismatch: response task ID=%d durable task ID=%d; got %v, want %v", initial.GetScheduledEvent().GetTaskId(), events[4].GetTaskId(), initial.GetScheduledEvent(), events[4])
		}
		if initial.GetAttempt() != 1 || initial.GetClock() == nil || initial.GetStartedTime() == nil || initial.GetCurrentAttemptScheduledTime() == nil || initial.GetWorkflowType().GetName() != "start-race" || initial.GetWorkflowNamespace() != env.Namespace || initial.GetRetryPolicy().GetMaximumAttempts() != 5 {
			return fmt.Errorf("unexpected first response for namespace %q: %v", env.Namespace, initial)
		}
		want := &history.RecordActivityTaskStartedResponse{
			ScheduledEvent: initial.ScheduledEvent, CurrentAttemptScheduledTime: initial.CurrentAttemptScheduledTime,
			StartedTime: initial.StartedTime, Attempt: 1, Clock: initial.Clock, Priority: initial.Priority,
		}
		for _, stamp := range []int32{0, 1} {
			replay := start(winner.id, scheduled, stamp)
			if replay.err != nil || !proto.Equal(replay.response, want) {
				return fmt.Errorf("takeover=%t replay stamp=%d: %v %v, want %v", takeover, stamp, replay.response, replay.err, want)
			}
		}
		if err := terminalStatus(start("different", scheduled, 1).err, servererror.NewTaskAlreadyStarted("Activity")); err != nil {
			return fmt.Errorf("conflict before stamp validation: %w", err)
		}
		state, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: workflow.namespaceID, Execution: workflow.execution(workflow.runID)})
		if err != nil {
			return err
		}
		activities := state.GetDatabaseMutableState().GetActivityInfos()
		activity := activities[scheduled]
		if len(activities) != 1 || activity.GetStartedEventId() != common.TransientEventID || activity.GetAttempt() != 1 || activity.GetRequestId() != winner.id || activity.GetStartedIdentity() != "worker-"+winner.id || !proto.Equal(activity.GetStartedClock(), initial.Clock) || !proto.Equal(activity.GetStartedTime(), initial.StartedTime) || !proto.Equal(activity.GetScheduledTime(), initial.CurrentAttemptScheduledTime) {
			return fmt.Errorf("takeover=%t persisted winner mismatch: %v", takeover, activities)
		}
		after, err := workflow.history(ctx, workflow.runID)
		if err != nil {
			return err
		}
		if len(after) != len(events) || !proto.Equal(after[len(after)-1], events[4]) {
			return fmt.Errorf("takeover=%t transient start changed history: %v", takeover, after)
		}
	}
	return nil
}}
