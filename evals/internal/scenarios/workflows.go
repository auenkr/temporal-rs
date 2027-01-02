package scenarios

import (
	"context"
	"errors"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const (
	finishSignal = "finish"
	stateQuery   = "state"
	addUpdate    = "add"

	waiting = "waiting"
)

func register(w worker.Worker) {
	w.RegisterWorkflow(completeWorkflow)
	w.RegisterActivity(echo)
	w.RegisterWorkflow(activityWorkflow)
	w.RegisterWorkflow(waitWorkflow)
	w.RegisterWorkflow(closeOutcomeWorkflow)
	w.RegisterWorkflow(updateWorkflow)
	w.RegisterWorkflow(blockedUpdateWorkflow)
	w.RegisterWorkflow(timerWorkflow)
	w.RegisterWorkflow(timeChainWorkflow)
	w.RegisterWorkflow(clockParent)
	w.RegisterWorkflow(deliveryParent)
	w.RegisterWorkflow(deliveryChild)
	w.RegisterWorkflow(cronClockParent)
	w.RegisterWorkflow(cronClockChild)
	w.RegisterWorkflow(calendarParent)
	w.RegisterWorkflow(calendarChild)
	w.RegisterWorkflow(parentWorkflow)
	w.RegisterWorkflow(policyParent)
	w.RegisterWorkflow(cronParent)
	w.RegisterWorkflow(policyChild)
	w.RegisterWorkflow(continueWorkflow)
	w.RegisterWorkflow(cancelWorkflow)
	w.RegisterWorkflow(phasedWorkflow)
	w.RegisterWorkflow(timeoutsWorkflow)
	w.RegisterWorkflow(continueAndWait)
	w.RegisterActivity(slowFirstAttempt)
	w.RegisterWorkflow(externalWorkflow)
	w.RegisterWorkflow(externalTarget)
}

func echo(_ context.Context, value string) (string, error) {
	return value, nil
}

func runEcho(ctx workflow.Context, value string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: 100 * time.Millisecond},
	})
	var result string
	err := workflow.ExecuteActivity(ctx, echo, value).Get(ctx, &result)
	return result, err
}

func activityWorkflow(ctx workflow.Context, value string) (string, error) {
	return runEcho(ctx, value)
}

// waitWorkflow returns the payload of the finish signal and exposes its state through a query.
func waitWorkflow(ctx workflow.Context) (string, error) {
	state := waiting
	if err := workflow.SetQueryHandler(ctx, stateQuery, func() (string, error) { return state, nil }); err != nil {
		return "", err
	}
	var value string
	workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, &value)
	state = "finished:" + value
	return value, nil
}

func closeOutcomeWorkflow(ctx workflow.Context) (string, error) {
	outcome, err := waitWorkflow(ctx)
	if err != nil {
		return "", err
	}
	switch outcome {
	case "continue":
		return "", workflow.NewContinueAsNewError(ctx, completeWorkflow, "successor")
	case "failure":
		return "", temporal.NewNonRetryableApplicationError("close failure", "CloseProbe", nil, "failure detail")
	default:
		return outcome, nil
	}
}

func updateWorkflow(ctx workflow.Context) (int, error) {
	total := 0
	err := workflow.SetUpdateHandlerWithOptions(ctx, addUpdate,
		func(_ workflow.Context, n int) (int, error) {
			total += n
			return total, nil
		},
		workflow.UpdateHandlerOptions{Validator: func(n int) error {
			if n < 0 {
				return errors.New("negative")
			}
			return nil
		}},
	)
	if err != nil {
		return 0, err
	}
	workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, nil)
	return total, nil
}

func blockedUpdateWorkflow(ctx workflow.Context) (int, error) {
	total := 0
	err := workflow.SetUpdateHandler(ctx, addUpdate, func(handler workflow.Context, amount int) (int, error) {
		workflow.GetSignalChannel(handler, "release").Receive(handler, nil)
		total += amount
		return total, nil
	})
	if err != nil {
		return 0, err
	}
	workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, nil)
	return total, nil
}

func timerWorkflow(ctx workflow.Context, d time.Duration) error {
	return workflow.Sleep(ctx, d)
}

func parentWorkflow(ctx workflow.Context, value string) (string, error) {
	var result string
	err := workflow.ExecuteChildWorkflow(ctx, activityWorkflow, value).Get(ctx, &result)
	return "child:" + result, err
}

func continueWorkflow(ctx workflow.Context, remaining, runs int) (int, error) {
	if remaining > 0 {
		return 0, workflow.NewContinueAsNewError(ctx, continueWorkflow, remaining-1, runs+1)
	}
	return runs + 1, nil
}

// cancelWorkflow waits for cancellation and then runs a cleanup activity.
func cancelWorkflow(ctx workflow.Context) error {
	err := workflow.Sleep(ctx, time.Hour)
	if !temporal.IsCanceledError(err) {
		return errors.New("expected cancellation")
	}
	cleanup, _ := workflow.NewDisconnectedContext(ctx)
	if _, cleanupErr := runEcho(cleanup, "cleanup"); cleanupErr != nil {
		return cleanupErr
	}
	return err
}

// phasedWorkflow is interrupted by a service restart while a timer and a signal are outstanding.
func phasedWorkflow(ctx workflow.Context, timer time.Duration) (string, error) {
	state := "starting"
	if err := workflow.SetQueryHandler(ctx, stateQuery, func() (string, error) { return state, nil }); err != nil {
		return "", err
	}
	before, err := runEcho(ctx, "before")
	if err != nil {
		return "", err
	}
	timerFuture := workflow.NewTimer(ctx, timer)
	state = waiting
	var signal string
	workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, &signal)
	if err := timerFuture.Get(ctx, nil); err != nil {
		return "", err
	}
	after, err := runEcho(ctx, "after")
	return before + "," + signal + "," + after, err
}

func completeWorkflow(_ workflow.Context, input string) (string, error) {
	return "completed:" + input, nil
}
