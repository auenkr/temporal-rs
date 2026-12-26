package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"
)

var FrontendPauseTime = Scenario{Name: "frontend_pause_time", Once: true, Run: frontendPauseTime}

func pauseTimeStatus(label string, err error, code codes.Code, message string) error {
	s := serviceerror.ToStatus(err)
	if s.Code() != code || s.Message() != message {
		return fmt.Errorf("%s got %v, want %v %q", label, err, code, message)
	}
	fmt.Printf("PAUSE_TIME %s %s\n", label, code)
	return nil
}

func frontendPauseTime(ctx context.Context, base *Env) error {
	if err := exercisePause(ctx, base, false); err != nil {
		return err
	}
	enabled, err := SetupNamespace(ctx, base.Cluster, "frontend-pause-enabled")
	if err != nil {
		return err
	}
	defer enabled.Close()
	if err := exercisePause(ctx, enabled, true); err != nil {
		return err
	}
	return exerciseFastForward(ctx, enabled)
}

func exercisePause(ctx context.Context, e *Env, enabled bool) error {
	run, err := e.start(ctx, waitWorkflow)
	if err != nil {
		return err
	}
	if err := e.waitForState(ctx, run, waiting); err != nil {
		return err
	}
	svc := e.Client.WorkflowService()
	pause := func(id string) error {
		_, err := svc.PauseWorkflowExecution(ctx, &wf.PauseWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: run.GetID(), RunId: run.GetRunID(), Identity: "paired", Reason: "maintenance", RequestId: id,
		})
		return err
	}
	resume := func(reason string) error {
		_, err := svc.UnpauseWorkflowExecution(ctx, &wf.UnpauseWorkflowExecutionRequest{
			Namespace: e.Namespace, WorkflowId: run.GetID(), RunId: run.GetRunID(), Identity: "paired", Reason: reason, RequestId: uuid.NewString(),
		})
		return err
	}
	if err := pauseTimeStatus("unpaused", resume("resume"), codes.FailedPrecondition, "workflow is not paused."); err != nil {
		return err
	}
	if !enabled {
		if err := pauseTimeStatus("disabled pause", pause("disabled"), codes.Unimplemented, "workflow pause is not enabled for namespace: "+e.Namespace); err != nil {
			return err
		}
		_, err := svc.PollWorkflowExecutionTimeSkipping(ctx, &wf.PollWorkflowExecutionTimeSkippingRequest{
			Namespace: e.Namespace, WorkflowExecution: &common.WorkflowExecution{WorkflowId: run.GetID()}, FastForwardId: "disabled",
		})
		if err := pauseTimeStatus("disabled poll", err, codes.PermissionDenied, "workflow time skipping is not enabled for the namespace"); err != nil {
			return err
		}
	} else {
		if err := pauseTimeStatus("long reason", resume(strings.Repeat("x", 4096)), codes.InvalidArgument, "reason is too long."); err != nil {
			return err
		}
		for range 2 {
			if err := pause("pause-1"); err != nil {
				return fmt.Errorf("pause or replay: %w", err)
			}
		}
		if err := pauseTimeStatus("conflicting pause", pause("pause-2"), codes.FailedPrecondition, "workflow is already paused."); err != nil {
			return err
		}
		d, err := e.Client.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		info := d.GetWorkflowExtendedInfo().GetPauseInfo()
		if err != nil || d.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_PAUSED || info.GetReason() != "maintenance" || info.GetIdentity() != "paired" || info.GetPausedTime() == nil {
			return fmt.Errorf("paused state %v %v", d, err)
		}
	}
	if err := e.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "received"); err != nil {
		return err
	}
	if enabled {
		if err := resume("resume"); err != nil {
			return fmt.Errorf("unpause: %w", err)
		}
	}
	var result string
	if err := run.Get(ctx, &result); err != nil || result != "received" {
		return fmt.Errorf("signal result %q %v", result, err)
	}
	if enabled {
		for _, event := range []enums.EventType{enums.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED} {
			count, err := e.countEvents(ctx, run, event)
			if err != nil || count != 1 {
				return fmt.Errorf("%v count %d %v", event, count, err)
			}
		}
		fmt.Println("PAUSE_TIME paused once, resumed once, signal delivered")
	}
	return nil
}

func exerciseFastForward(ctx context.Context, e *Env) error {
	svc := e.Client.WorkflowService()
	id := uuid.NewString()
	const ff = "paired-forward"
	started, err := svc.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace: e.Namespace, WorkflowId: id, RequestId: uuid.NewString(), WorkflowType: &common.WorkflowType{Name: "waitWorkflow"},
		TaskQueue: &tq.TaskQueue{Name: taskQueue}, WorkflowRunTimeout: durationpb.New(24 * time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second),
		TimeSkippingConfig: &common.TimeSkippingConfig{Enabled: true, FastForwardConfig: &common.FastForwardConfig{Id: ff, Duration: durationpb.New(30 * time.Minute)}},
	})
	if err != nil {
		return fmt.Errorf("start fast-forward: %w", err)
	}
	poll := func(run, token string) (*wf.PollWorkflowExecutionTimeSkippingResponse, error) {
		attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return svc.PollWorkflowExecutionTimeSkipping(attempt, &wf.PollWorkflowExecutionTimeSkippingRequest{
			Namespace: e.Namespace, WorkflowExecution: &common.WorkflowExecution{WorkflowId: id, RunId: run}, FastForwardId: token,
		})
	}
	_, err = poll(started.RunId, ff)
	if err := pauseTimeStatus("specific run", err, codes.InvalidArgument, "polling workflow execution time skipping for a specific run ID is not supported"); err != nil {
		return err
	}
	_, err = poll("", "  ")
	if err := pauseTimeStatus("blank token", err, codes.InvalidArgument, "time-skipping config invalid: fast_forward_id must be set"); err != nil {
		return err
	}
	for range 2 {
		r, err := poll("", ff)
		if err != nil || r.GetFastForwardPollingResult() != enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED || !r.GetFastForwardInfo().GetHasCompleted() || r.GetFastForwardInfo().GetFastForwardId() != ff || r.GetFailedReason() != "" {
			return fmt.Errorf("completed fast-forward %v %v", r, err)
		}
	}
	r, err := poll("", "different")
	if err != nil || r.GetFastForwardPollingResult() != enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED || r.GetFailedReason() != "the requested fast_forward_id does not match the execution's current fast-forward" || r.GetFastForwardInfo().GetFastForwardId() != ff {
		return fmt.Errorf("mismatched fast-forward %v %v", r, err)
	}
	if err := e.Client.SignalWorkflow(ctx, id, started.RunId, finishSignal, "after skip"); err != nil {
		return err
	}
	var result string
	if err := e.Client.GetWorkflow(ctx, id, started.RunId).Get(ctx, &result); err != nil || result != "after skip" {
		return fmt.Errorf("after skip %q %v", result, err)
	}
	fmt.Println("PAUSE_TIME completed twice, mismatched ID failed, signal delivered")
	return nil
}
