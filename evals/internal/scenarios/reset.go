package scenarios

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// ResetHandoff resets a workflow while its shard moves between the History
// implementation under test and Go. It polls without an SDK worker, so that
// each history is exact and the same for both implementations.
func ResetHandoff(original string) Scenario {
	return Scenario{Name: "reset_handoff", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		queue := "reset-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "reset")
		if err != nil {
			return err
		}
		w := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}
		return w.run(ctx, original, run.GetRunID())
	}}
}

type resetWorkflow struct {
	env                    *Env
	namespaceID, id, queue string
}

var (
	resetPrefix = []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
	}
	completedTask = []enumspb.EventType{
		enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED,
		enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
	}
)

func (w resetWorkflow) run(ctx context.Context, original, first string) error {
	if err := w.completeTask(ctx, first, false); err != nil {
		return err
	}
	if err := w.signal(ctx, first, "a"); err != nil {
		return err
	}
	if _, err := w.poll(ctx, first); err != nil {
		return err
	}
	// It is buffered until the reset ends the workflow task.
	if err := w.signal(ctx, first, "b"); err != nil {
		return err
	}

	// The base run is the running one.
	second, err := w.reset(ctx, first, "reset-1")
	if err != nil {
		return err
	}
	again, err := w.reset(ctx, first, "reset-1")
	if err != nil {
		return err
	}
	if err := equal("run of the repeated reset", again, second); err != nil {
		return err
	}
	if err := w.wantTerminated(ctx, first); err != nil {
		return err
	}
	if err := w.wantHistory(ctx, second, first, resetPrefix); err != nil {
		return err
	}
	if err := w.env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := w.wantState(ctx, first, second); err != nil {
		return err
	}
	if err := w.completeTask(ctx, second, true); err != nil {
		return err
	}
	completed := slices.Concat(resetPrefix, completedTask, []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED})
	if err := w.wantHistory(ctx, second, first, completed); err != nil {
		return err
	}

	// Go resets the older run, and the implementation under test goes on.
	third, err := w.reset(ctx, first, "reset-2")
	if err != nil {
		return err
	}
	if err := w.env.Cluster.SwapHistory(ctx, original); err != nil {
		return err
	}
	if err := w.wantState(ctx, first, third); err != nil {
		return err
	}
	if err := w.completeTask(ctx, third, false); err != nil {
		return err
	}
	if err := w.wantHistory(ctx, third, first, slices.Concat(resetPrefix, completedTask)); err != nil {
		return err
	}

	// The same reset, but of an older run while another one is running.
	fourth, err := w.reset(ctx, first, "reset-3")
	if err != nil {
		return err
	}
	if err := w.wantTerminated(ctx, third); err != nil {
		return err
	}
	if err := w.wantHistory(ctx, fourth, first, resetPrefix); err != nil {
		return err
	}
	if err := w.env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := w.wantState(ctx, first, fourth); err != nil {
		return err
	}
	if err := w.completeTask(ctx, fourth, true); err != nil {
		return err
	}
	if err := w.env.Cluster.SwapHistory(ctx, original); err != nil {
		return err
	}
	for _, run := range []string{second, fourth} {
		if err := w.wantHistory(ctx, run, first, completed); err != nil {
			return err
		}
	}
	return nil
}

func (w resetWorkflow) execution(run string) *commonpb.WorkflowExecution {
	return &commonpb.WorkflowExecution{WorkflowId: w.id, RunId: run}
}

func (w resetWorkflow) signal(ctx context.Context, run, name string) error {
	return w.env.Client.SignalWorkflow(ctx, w.id, run, name, name)
}

func (w resetWorkflow) reset(ctx context.Context, run, request string) (string, error) {
	response, err := w.env.Client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: w.env.Namespace, WorkflowExecution: w.execution(run),
		Reason: request, WorkflowTaskFinishEventId: 4, RequestId: request,
	})
	if err != nil {
		return "", fmt.Errorf("%s: %w", request, err)
	}
	return response.GetRunId(), nil
}

func (w resetWorkflow) poll(ctx context.Context, run string) (*workflowservice.PollWorkflowTaskQueueResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		task, err := w.env.Client.WorkflowService().PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: w.env.Namespace, Identity: "reset",
			TaskQueue: &taskqueuepb.TaskQueue{Name: w.queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		})
		if err != nil {
			return nil, fmt.Errorf("poll: %w", err)
		}
		if len(task.GetTaskToken()) != 0 {
			return task, equal("run of the workflow task", task.GetWorkflowExecution().GetRunId(), run)
		}
	}
}

func (w resetWorkflow) completeTask(ctx context.Context, run string, workflow bool) error {
	var commands []*commandpb.Command
	if workflow {
		commands = append(commands, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
			},
		})
	}
	return w.sendCommands(ctx, run, commands...)
}

func (w resetWorkflow) sendCommands(ctx context.Context, run string, commands ...*commandpb.Command) error {
	task, err := w.poll(ctx, run)
	if err != nil {
		return err
	}
	_, err = w.env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: w.env.Namespace, Identity: "reset", TaskToken: task.GetTaskToken(), Commands: commands,
	})
	return err
}

func (w resetWorkflow) history(ctx context.Context, run string) ([]*historypb.HistoryEvent, error) {
	var events []*historypb.HistoryEvent
	pages := w.env.Client.GetWorkflowHistory(ctx, w.id, run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for pages.HasNext() {
		event, err := pages.Next()
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, nil
}

func (w resetWorkflow) wantTerminated(ctx context.Context, run string) error {
	events, err := w.history(ctx, run)
	if err != nil {
		return err
	}
	last := events[len(events)-1]
	if err := equal("last event of the replaced run", last.GetEventType(), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED); err != nil {
		return err
	}
	return equal("identity of the termination", last.GetWorkflowExecutionTerminatedEventAttributes().GetIdentity(), "history-resetter")
}

// wantHistory checks a run that was reset from base before event 4.
func (w resetWorkflow) wantHistory(ctx context.Context, run, base string, want []enumspb.EventType) error {
	events, err := w.history(ctx, run)
	if err != nil {
		return err
	}
	var types []enumspb.EventType
	var signals []string
	for i, event := range events {
		if event.GetEventId() != int64(i+1) {
			return fmt.Errorf("event %d of run %s has ID %d", i+1, run, event.GetEventId())
		}
		types = append(types, event.GetEventType())
		if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
			signals = append(signals, signal.GetSignalName())
		}
	}
	if !slices.Equal(types, want) {
		return fmt.Errorf("history of run %s is %v, want %v", run, types, want)
	}
	if !slices.Equal(signals, []string{"a", "b"}) {
		return fmt.Errorf("signals of run %s are %v", run, signals)
	}
	failed := events[3].GetWorkflowTaskFailedEventAttributes()
	if failed.GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW || failed.GetBaseRunId() != base || failed.GetNewRunId() != run ||
		failed.GetIdentity() != "history-service" || failed.GetFailure().GetResetWorkflowFailureInfo() == nil {
		return fmt.Errorf("unexpected failed workflow task %v", failed)
	}
	return nil
}

// wantState asks the current History host how the runs refer to each other.
func (w resetWorkflow) wantState(ctx context.Context, base, reset string) error {
	before, err := w.env.Client.DescribeWorkflowExecution(ctx, w.id, base)
	if err != nil {
		return err
	}
	if err := equal("described reset run", before.GetWorkflowExtendedInfo().GetResetRunId(), reset); err != nil {
		return err
	}
	after, err := w.env.Client.DescribeWorkflowExecution(ctx, w.id, reset)
	if err != nil {
		return err
	}
	last := after.GetWorkflowExtendedInfo().GetLastResetTime()
	start := after.GetWorkflowExecutionInfo().GetStartTime()
	if last == nil || start == nil || !last.AsTime().Equal(start.AsTime()) {
		return fmt.Errorf("last reset time %v, want run start %v", last, start)
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	info := func(run string) (*persistencepb.WorkflowExecutionInfo, error) {
		response, err := historyservice.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{
			NamespaceId: w.namespaceID, Execution: w.execution(run),
		})
		if err != nil {
			return nil, fmt.Errorf("describe run %s: %w", run, err)
		}
		return response.GetDatabaseMutableState().GetExecutionInfo(), nil
	}
	state, err := info(base)
	if err != nil {
		return err
	}
	if state.GetResetRunId() != reset || !state.GetWorkflowWasReset() {
		return fmt.Errorf("base run refers to run %q, want %q; was reset: %t", state.GetResetRunId(), reset, state.GetWorkflowWasReset())
	}
	if state, err = info(reset); err != nil {
		return err
	}
	origin := state.GetBaseExecutionInfo()
	if origin.GetRunId() != base || origin.GetLowestCommonAncestorEventId() != 3 {
		return fmt.Errorf("reset run has base %v, want run %s and event 3", origin, base)
	}
	return nil
}
