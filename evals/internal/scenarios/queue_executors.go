package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"
)

// queueExecutors covers the timer and transfer tasks that no other scenario needs. The cases mostly
// wait for timers, so they run at the same time.
func queueExecutors(ctx context.Context, e *Env) error {
	if os.Getenv("DESCRIBE_PROBE") == "true" {
		if os.Getenv("GITHUB_ACTIONS") != "true" || missingTraceDir() == "" || os.Getenv("SQL_HOST") != "127.0.0.1" {
			return fmt.Errorf("requires isolated History trace")
		}
		for _, running := range []bool{false, true} {
			if err := deleteWorkflow(ctx, e, running); err != nil {
				return err
			}
		}
		for _, pair := range [][2]string{
			{"38067496-fb5a-4c8b-8f83-16994e4ae5e2", "01a2c025-328f-7e58-948d-ef1e24d71d2d"},
			{"e2898d84-63f7-4588-b702-7e8ee11831f5", "01a2c025-3290-767f-b376-9f2f6e8f254d"},
			{"400e58b8-ab77-42b9-b4e8-a258436096be", "83ff0237-22a5-4f82-8b43-6143b8042a23"},
			{"bf3bedb0-17ff-423d-8b36-1f0dbddf74dc", "c4b4b4b6-8d7e-4a87-9e7b-21ed1196c1d5"},
		} {
			if err := e.wantDeleted(ctx, e.Namespace, pair[0], pair[1]); err != nil {
				return err
			}
		}
		return nil
	}
	cases := []struct {
		name string
		run  func(context.Context, *Env) error
	}{
		{"run timeout", runTimeout},
		{"execution timeout", executionTimeout},
		{"start delay", startDelay},
		{"activity timeouts", activityTimeouts},
		{"external workflows", externalWorkflows},
		{"delete closed", func(ctx context.Context, e *Env) error { return deleteWorkflow(ctx, e, false) }},
		{"delete running", func(ctx context.Context, e *Env) error { return deleteWorkflow(ctx, e, true) }},
		{"speculative timeout", speculativeTimeout},
	}
	results := make(chan error, len(cases))
	for _, c := range cases {
		go func() {
			err := c.run(ctx, e)
			if err != nil {
				err = fmt.Errorf("%s: %w", c.name, err)
			}
			results <- err
		}()
	}
	var all error
	for range cases {
		all = errors.Join(all, <-results)
	}
	return all
}

// lastEvent waits for the end of a run. It takes the event from the whole history: to a request for
// the close event only, the server answers with a made up WorkflowExecutionContinuedAsNew if there
// is a next run and the client does not say that it follows the runs itself.
func (e *Env) lastEvent(ctx context.Context, id, runID string) (*historypb.HistoryEvent, error) {
	closed := e.Client.GetWorkflowHistory(ctx, id, runID, true, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	if !closed.HasNext() {
		return nil, fmt.Errorf("no close event in %s/%s", id, runID)
	}
	if _, err := closed.Next(); err != nil {
		return nil, err
	}
	var last *historypb.HistoryEvent
	events := e.Client.GetWorkflowHistory(ctx, id, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			return nil, err
		}
		last = event
	}
	if last == nil {
		return nil, fmt.Errorf("no history of %s/%s", id, runID)
	}
	return last, nil
}

// wantTimeout waits for the end of a run and returns the ID of the next one.
func (e *Env) wantTimeout(ctx context.Context, id, runID string, state enumspb.RetryState) (string, error) {
	event, err := e.lastEvent(ctx, id, runID)
	if err != nil {
		return "", err
	}
	if err := equal("last event", event.GetEventType(), enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT); err != nil {
		return "", err
	}
	a := event.GetWorkflowExecutionTimedOutEventAttributes()
	return a.GetNewExecutionRunId(), equal("retry state", a.GetRetryState(), state)
}

func runTimeout(ctx context.Context, e *Env) error {
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                 uuid.NewString(),
		TaskQueue:          taskQueue,
		WorkflowRunTimeout: 2 * time.Second,
		RetryPolicy:        &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond, MaximumAttempts: 2},
	}, waitWorkflow)
	if err != nil {
		return err
	}
	next, err := e.wantTimeout(ctx, run.GetID(), run.GetRunID(), enumspb.RETRY_STATE_IN_PROGRESS)
	if err != nil {
		return fmt.Errorf("first run: %w", err)
	}
	if next == "" {
		return errors.New("no second run")
	}
	last, err := e.wantTimeout(ctx, run.GetID(), next, enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED)
	if err != nil {
		return fmt.Errorf("second run: %w", err)
	}
	return equal("third run", last, "")
}

func executionTimeout(ctx context.Context, e *Env) error {
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       uuid.NewString(),
		TaskQueue:                taskQueue,
		WorkflowExecutionTimeout: 2 * time.Second,
		RetryPolicy:              &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond},
	}, waitWorkflow)
	if err != nil {
		return err
	}
	next, err := e.wantTimeout(ctx, run.GetID(), run.GetRunID(), enumspb.RETRY_STATE_TIMEOUT)
	if err != nil {
		return err
	}
	if err := equal("next run", next, ""); err != nil {
		return err
	}
	// The first run has a run timeout instead of the timer for the whole chain. The second has that.
	chain, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                       uuid.NewString(),
		TaskQueue:                taskQueue,
		WorkflowExecutionTimeout: 4 * time.Second,
	}, continueAndWait, true)
	if err != nil {
		return err
	}
	firstRunID := chain.GetRunID()
	var timeout *temporal.TimeoutError
	if err := chain.Get(ctx, nil); !errors.As(err, &timeout) {
		return fmt.Errorf("chain returned %v, want TimeoutError", err)
	}
	first, err := e.lastEvent(ctx, chain.GetID(), firstRunID)
	if err != nil {
		return err
	}
	second := first.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
	if second == "" {
		return fmt.Errorf("first run ended with %v, want a second run", first.GetEventType())
	}
	next, err = e.wantTimeout(ctx, chain.GetID(), second, enumspb.RETRY_STATE_TIMEOUT)
	if err != nil {
		return fmt.Errorf("second run: %w", err)
	}
	return equal("third run", next, "")
}

func continueAndWait(ctx workflow.Context, again bool) error {
	if again {
		return workflow.NewContinueAsNewError(ctx, continueAndWait, false)
	}
	return workflow.Sleep(ctx, time.Hour)
}

func startDelay(ctx context.Context, e *Env) error {
	const delay = 2 * time.Second
	started := time.Now()
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:         uuid.NewString(),
		TaskQueue:  taskQueue,
		StartDelay: delay,
	}, completeWorkflow, "late")
	if err != nil {
		return err
	}
	if err := wantResult(ctx, run, "completed:late"); err != nil {
		return err
	}
	if elapsed := time.Since(started); elapsed < delay {
		return fmt.Errorf("completed after %s, want at least %s", elapsed, delay)
	}
	return nil
}

// slowFirstAttempt does not answer its first attempt in time.
func slowFirstAttempt(ctx context.Context) (string, error) {
	if activity.GetInfo(ctx).Attempt == 1 {
		time.Sleep(4 * time.Second)
	}
	return "done", nil
}

func timeoutsWorkflow(ctx workflow.Context) ([]string, error) {
	once := &temporal.RetryPolicy{MaximumAttempts: 1}
	unpolled := "unpolled-" + workflow.GetInfo(ctx).WorkflowExecution.ID
	var futures []workflow.Future
	for _, options := range []workflow.ActivityOptions{
		{TaskQueue: unpolled, ScheduleToStartTimeout: time.Second, StartToCloseTimeout: 20 * time.Second},
		{StartToCloseTimeout: time.Second, RetryPolicy: once},
		{HeartbeatTimeout: time.Second, StartToCloseTimeout: 20 * time.Second, RetryPolicy: once},
		{ScheduleToCloseTimeout: 2 * time.Second},
		{StartToCloseTimeout: time.Second, RetryPolicy: &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond}},
	} {
		futures = append(futures, workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), slowFirstAttempt))
	}
	var results []string
	for _, future := range futures {
		var result string
		var timeout *temporal.TimeoutError
		err := future.Get(ctx, &result)
		if errors.As(err, &timeout) {
			result = timeout.TimeoutType().String()
		} else if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return results, nil
}

func activityTimeouts(ctx context.Context, e *Env) error {
	run, err := e.start(ctx, timeoutsWorkflow)
	if err != nil {
		return err
	}
	var got []string
	if err := run.Get(ctx, &got); err != nil {
		return err
	}
	want := []string{"ScheduleToStart", "StartToClose", "Heartbeat", "ScheduleToClose", "done"}
	if !slices.Equal(got, want) {
		return fmt.Errorf("activities returned %v, want %v", got, want)
	}
	return e.wantEvents(ctx, run, enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, 4)
}

// externalWorkflow signals and then cancels a target, a workflow that does not exist, and itself.
func externalWorkflow(ctx workflow.Context, target string) ([]bool, error) {
	self := workflow.GetInfo(ctx).WorkflowExecution.ID
	var arrived []bool
	for _, id := range []string{target, target + "-missing", self} {
		err := workflow.SignalExternalWorkflow(ctx, id, "", finishSignal, "from outside").Get(ctx, nil)
		arrived = append(arrived, err == nil)
	}
	for _, id := range []string{target, target + "-missing"} {
		err := workflow.RequestCancelExternalWorkflow(ctx, id, "").Get(ctx, nil)
		arrived = append(arrived, err == nil)
	}
	return arrived, nil
}

func externalTarget(ctx workflow.Context) error {
	var value string
	workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, &value)
	if value != "from outside" {
		return fmt.Errorf("unexpected signal %q", value)
	}
	return workflow.Sleep(ctx, time.Hour)
}

func externalWorkflows(ctx context.Context, e *Env) error {
	target, err := e.start(ctx, externalTarget)
	if err != nil {
		return err
	}
	run, err := e.start(ctx, externalWorkflow, target.GetID())
	if err != nil {
		return err
	}
	var got []bool
	if err := run.Get(ctx, &got); err != nil {
		return err
	}
	if want := []bool{true, false, false, true, false}; !slices.Equal(got, want) {
		return fmt.Errorf("requests arrived: %v, want %v", got, want)
	}
	for _, check := range []struct {
		kind  enumspb.EventType
		count int
	}{
		{enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED, 1},
		{enumspb.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED, 2},
		{enumspb.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED, 1},
		{enumspb.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED, 1},
	} {
		if err := e.wantEvents(ctx, run, check.kind, check.count); err != nil {
			return err
		}
	}
	var canceled *temporal.CanceledError
	if err := target.Get(ctx, nil); !errors.As(err, &canceled) {
		return fmt.Errorf("target returned %v, want CanceledError", err)
	}
	return e.wantSource(ctx, target, run)
}

// wantSource checks that the target names the workflow behind its one signal and cancel request.
func (e *Env) wantSource(ctx context.Context, target, source client.WorkflowRun) error {
	history := e.Client.GetWorkflowHistory(ctx, target.GetID(), target.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var sources []*commonpb.WorkflowExecution
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			return err
		}
		switch event.GetEventType() {
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
			sources = append(sources, event.GetWorkflowExecutionSignaledEventAttributes().GetExternalWorkflowExecution())
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED:
			a := event.GetWorkflowExecutionCancelRequestedEventAttributes()
			if a.GetExternalInitiatedEventId() == 0 {
				return errors.New("cancel request without the ID of the initiated event")
			}
			sources = append(sources, a.GetExternalWorkflowExecution())
		}
	}
	if err := equal("signals and cancel requests", len(sources), 2); err != nil {
		return err
	}
	for _, execution := range sources {
		if execution.GetWorkflowId() != source.GetID() || execution.GetRunId() != source.GetRunID() {
			return fmt.Errorf("request came from %v, want %s/%s", execution, source.GetID(), source.GetRunID())
		}
	}
	return nil
}

func (e *Env) countVisible(ctx context.Context, namespace, id string) (int64, error) {
	response, err := e.Client.WorkflowService().CountWorkflowExecutions(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Namespace: namespace,
		Query:     fmt.Sprintf("WorkflowId = %q", id),
	})
	return response.GetCount(), err
}

// wantDeleted waits until neither the run nor its visibility record is left.
func (e *Env) wantDeleted(ctx context.Context, namespace, id, runID string) error {
	return eventually(ctx, 45*time.Second, func() error {
		_, err := e.Client.WorkflowService().DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: namespace,
			Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: runID},
		})
		var notFound *serviceerror.NotFound
		if !errors.As(err, &notFound) {
			return fmt.Errorf("describe returned %v, want NotFound", err)
		}
		if dir := missingTraceDir(); dir != "" {
			rows, err := chainSQL(ctx, id, `SELECT (SELECT count(*) FROM executions WHERE workflow_id=:'wid'),(SELECT count(*) FROM current_executions WHERE workflow_id=:'wid');`)
			if err != nil || rows != "0|0" {
				return fmt.Errorf("expected absent execution and pointer, got %q: %v", rows, err)
			}
			st := serviceerror.ToStatus(notFound)
			data, err := json.Marshal(map[string]any{"namespace": namespace, "workflow": id, "run": runID,
				"type": fmt.Sprintf("%T", notFound), "code": st.Code().String(), "message": st.Message(), "details": st.Proto().Details})
			if err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(dir, runID+".json"), data, 0600); err != nil {
				return err
			}
		}
		count, err := e.countVisible(ctx, namespace, id)
		if err != nil {
			return err
		}
		return equal("visibility records", count, 0)
	})
}

func missingTraceDir() string {
	if os.Getenv("EVALS_SCENARIO") == "queue_executors" && os.Getenv("DESCRIBE_PROBE") == "true" {
		return os.Getenv("HISTORY_PEERS")
	}
	return ""
}

func deleteWorkflow(ctx context.Context, e *Env, running bool) error {
	run, err := e.start(ctx, waitWorkflow)
	if err != nil {
		return err
	}
	if !running {
		if err := e.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "end"); err != nil {
			return err
		}
		if err := wantResult(ctx, run, "end"); err != nil {
			return err
		}
	}
	err = eventually(ctx, 30*time.Second, func() error {
		count, err := e.countVisible(ctx, e.Namespace, run.GetID())
		if err != nil {
			return err
		}
		return equal("visibility records", count, 1)
	})
	if err != nil {
		return err
	}
	if missingTraceDir() != "" {
		before, err := e.Client.WorkflowService().DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
			Namespace: e.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
		})
		want := enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		if running {
			want = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
		}
		if err != nil || before.GetWorkflowExecutionInfo().GetStatus() != want {
			return fmt.Errorf("before delete expected %v: %v", want, err)
		}
	}
	_, err = e.Client.WorkflowService().DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{
		Namespace:         e.Namespace,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
	})
	if err != nil {
		return err
	}
	if err := e.wantDeleted(ctx, e.Namespace, run.GetID(), run.GetRunID()); err != nil {
		return err
	}
	if dir := missingTraceDir(); dir != "" {
		return os.WriteFile(filepath.Join(dir, fmt.Sprintf("running-%t", running)), []byte(run.GetRunID()), 0600)
	}
	return nil
}

var UpdateClose = Scenario{Name: "history_update_close", Run: speculativeTimeout}

// speculativeTimeout does not answer the workflow task of an update. That task is only in memory
// until it times out.
func speculativeTimeout(ctx context.Context, e *Env) error {
	id := uuid.NewString()
	queue := "speculative-" + id
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                  id,
		TaskQueue:           queue,
		WorkflowTaskTimeout: 2 * time.Second,
	}, "speculative")
	if err != nil {
		return err
	}
	service := e.Client.WorkflowService()
	poll := func() (*workflowservice.PollWorkflowTaskQueueResponse, error) {
		task, err := service.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: e.Namespace,
			TaskQueue: &taskqueuepb.TaskQueue{Name: queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Identity:  "queue-eval",
		})
		if err == nil && len(task.GetTaskToken()) == 0 {
			err = errors.New("poll returned no task")
		}
		return task, err
	}
	respond := func(task *workflowservice.PollWorkflowTaskQueueResponse, commands ...*commandpb.Command) error {
		_, err := service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: e.Namespace, Identity: "queue-eval", TaskToken: task.GetTaskToken(), Commands: commands,
		})
		return err
	}
	first, err := poll()
	if err != nil {
		return err
	}
	if err := respond(first); err != nil {
		return err
	}
	updated := make(chan error, 1)
	go func() {
		_, err := service.UpdateWorkflowExecution(ctx, &workflowservice.UpdateWorkflowExecutionRequest{
			Namespace:         e.Namespace,
			WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()},
			WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED},
			Request: &updatepb.Request{
				Meta:  &updatepb.Meta{UpdateId: "update", Identity: "queue-eval"},
				Input: &updatepb.Input{Name: "update"},
			},
		})
		updated <- err
	}()
	lost, err := poll()
	if err != nil {
		return err
	}
	if err := equal("messages of the lost task", len(lost.GetMessages()), 1); err != nil {
		return err
	}
	// Not the history itself: the server appends the events of the task to it, although it did not
	// write them. The written ones are the start and the first workflow task.
	description, err := service.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: e.Namespace,
		Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()},
	})
	if err != nil {
		return err
	}
	if err := equal("history length", description.GetWorkflowExecutionInfo().GetHistoryLength(), int64(4)); err != nil {
		return fmt.Errorf("the task is not speculative: %w", err)
	}
	again, err := poll()
	if err != nil {
		return err
	}
	if err := equal("messages of the second task", len(again.GetMessages()), 1); err != nil {
		return err
	}
	var stale *serviceerror.NotFound
	if err := respond(lost); !errors.As(err, &stale) {
		return fmt.Errorf("answer to the lost task returned %v, want NotFound", err)
	}
	err = respond(again, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
		},
	})
	if err != nil {
		return err
	}
	select {
	case updateErr := <-updated:
		var closed *serviceerror.NotFound
		if !errors.As(updateErr, &closed) || closed.Error() != "workflow update was aborted by closing workflow" {
			return fmt.Errorf("pending update after stale task and close: got %T %v, want closing workflow NotFound", updateErr, updateErr)
		}
		fmt.Printf("speculative stale=%q update=%T %q\n", stale.Error(), closed, closed.Error())
	case <-time.After(20 * time.Second):
		return errors.New("the caller of the update still waits after the end of the workflow")
	}
	if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, 1); err != nil {
		return err
	}
	return e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, 1)
}

// Retention needs config/retention.yaml: by default history stays for at least an hour.
var Retention = Scenario{Name: "retention", Run: retention}

func retention(ctx context.Context, e *Env) error {
	namespace := "evals-retention-" + uuid.NewString()
	service := e.Client.WorkflowService()
	_, err := service.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace:                        namespace,
		WorkflowExecutionRetentionPeriod: durationpb.New(5 * time.Second),
	})
	if err != nil {
		return err
	}
	id := uuid.NewString()
	var runID string
	err = eventually(ctx, 30*time.Second, func() error {
		response, err := service.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace:    namespace,
			WorkflowId:   id,
			RequestId:    id,
			WorkflowType: &commonpb.WorkflowType{Name: "retention"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "retention", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		})
		runID = response.GetRunId()
		return err
	})
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: runID}
	_, err = service.TerminateWorkflowExecution(ctx, &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: namespace, WorkflowExecution: execution, Reason: "retention",
	})
	if err != nil {
		return err
	}
	response, err := service.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: namespace, Execution: execution,
	})
	if err != nil {
		return fmt.Errorf("deleted too early: %w", err)
	}
	status := response.GetWorkflowExecutionInfo().GetStatus()
	if err := equal("status", status, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED); err != nil {
		return err
	}
	return e.wantDeleted(ctx, namespace, id, runID)
}
