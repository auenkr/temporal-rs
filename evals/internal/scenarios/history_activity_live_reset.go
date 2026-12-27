package scenarios

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

var HistoryActivityLiveReset = Scenario{Name: "history_activity_live_reset", Once: true, Run: runLiveReset}

func liveResetWorkflow(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ActivityID: "a", StartToCloseTimeout: 10 * time.Minute, HeartbeatTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 3},
	})
	var result string
	err := workflow.ExecuteActivity(ctx, "live-reset").Get(ctx, &result)
	return result, err
}

type liveResetProbe struct {
	pausedRetry
	run      client.WorkflowRun
	attempt  int32
	starts   atomic.Int32
	release  chan struct{}
	pending  chan struct{}
	original *persistence.ActivityInfo
}

func runLiveReset(ctx context.Context, env *Env) error {
	api := env.Client.WorkflowService()
	ns, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	for _, owner := range []string{"original", "takeover"} {
		var probes []*liveResetProbe
		for _, attempt := range []int32{1, 2} {
			probe := &liveResetProbe{attempt: attempt, release: make(chan struct{}), pending: make(chan struct{}, 1)}
			probe.api = api
			probe.resetWorkflow = resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "live-" + uuid.NewString()}
			started := make(chan []byte, 1)
			stop := make(chan struct{})
			poller := worker.New(env.Client, probe.queue, worker.Options{})
			poller.RegisterWorkflow(liveResetWorkflow)
			poller.RegisterActivityWithOptions(func(activityCtx context.Context) (string, error) {
				info := activity.GetInfo(activityCtx)
				probe.starts.Add(1)
				if info.Attempt < attempt {
					return "", errors.New("retry before reset")
				}
				select {
				case started <- append([]byte(nil), info.TaskToken...):
				case <-stop:
					return "", activity.ErrResultPending
				}
				select {
				case <-probe.release:
					if attempt == 2 {
						defer func() { probe.pending <- struct{}{} }()
						return "", activity.ErrResultPending
					}
					return "worker", nil
				case <-activityCtx.Done():
					return "", activityCtx.Err()
				case <-stop:
					return "", activity.ErrResultPending
				}
			}, activity.RegisterOptions{Name: "live-reset"})
			if err := poller.Start(); err != nil {
				return err
			}
			defer poller.Stop()
			defer close(stop)
			probe.run, err = env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: probe.id, TaskQueue: probe.queue}, liveResetWorkflow)
			if err != nil {
				return err
			}
			probe.runID = probe.run.GetRunID()
			select {
			case probe.token = <-started:
			case <-ctx.Done():
				return ctx.Err()
			}
			if err := probe.prepareLive(ctx); err != nil {
				return err
			}
			if err := probe.liveHeartbeat(ctx, owner+"-before"); err != nil {
				return err
			}
			probes = append(probes, probe)
		}
		if owner == "takeover" {
			if err := probes[0].swapHistory(ctx, "go"); err != nil {
				return err
			}
			for _, probe := range probes {
				if _, err := probe.liveState(ctx, "takeover-before-id"); err != nil {
					return err
				}
				if err := probe.liveHeartbeat(ctx, "takeover-after"); err != nil {
					return err
				}
			}
		}
		for _, probe := range probes {
			if err := probe.finishLive(ctx, owner); err != nil {
				return err
			}
		}
	}
	return nil
}

func (probe *liveResetProbe) prepareLive(ctx context.Context) error {
	if err := probe.progress(ctx, probe.token, "initial", false); err != nil {
		return err
	}
	info, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if info.GetAttempt() != probe.attempt || info.GetStartedEventId() == common.EmptyEventID || info.GetRequestId() == "" || info.GetStartedTime() == nil {
		return fmt.Errorf("missing live attempt %d: %v", probe.attempt, info)
	}
	probe.original = info
	if _, err := probe.api.PauseActivity(ctx, &ws.PauseActivityRequest{
		Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "live", RequestId: uuid.NewString(),
		Activity: &ws.PauseActivityRequest_Id{Id: "a"},
	}); err != nil {
		return err
	}
	if err := probe.progress(ctx, probe.token, "paused", true); err != nil {
		return err
	}
	_, err = probe.api.ResetActivity(ctx, &ws.ResetActivityRequest{
		Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "live", KeepPaused: true, ResetHeartbeat: true,
		Activity: &ws.ResetActivityRequest_Id{Id: "a"},
	})
	if err != nil {
		return err
	}
	_, err = probe.liveState(ctx, "paused")
	return err
}

func (probe *liveResetProbe) liveState(ctx context.Context, value string) (*persistence.ActivityInfo, error) {
	info, err := probe.persistedActivity(ctx)
	if err != nil {
		return nil, err
	}
	if !info.GetPaused() || !info.GetActivityReset() || !info.GetResetHeartbeats() || info.GetAttempt() != 1 ||
		info.GetStartedEventId() != probe.original.GetStartedEventId() || info.GetRequestId() != probe.original.GetRequestId() ||
		!proto.Equal(info.GetStartedTime(), probe.original.GetStartedTime()) || !proto.Equal(info.GetLastHeartbeatDetails(), progressPayload(value)) || info.GetLastHeartbeatUpdateTime() == nil {
		return nil, fmt.Errorf("unexpected live reset state for %s: %v", value, info)
	}
	return info, nil
}

func (probe *liveResetProbe) liveHeartbeat(ctx context.Context, phase string) error {
	before, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	response, err := probe.api.RecordActivityTaskHeartbeat(ctx, &ws.RecordActivityTaskHeartbeatRequest{
		Namespace: probe.env.Namespace, TaskToken: probe.token, Identity: "live", Details: progressPayload(phase),
	})
	heartbeatStatus := serviceerror.ToStatus(err)
	code := heartbeatStatus.Code()
	if probe.attempt == 1 {
		if err != nil || !response.GetActivityPaused() || !response.GetActivityReset() || response.GetCancelRequested() {
			return fmt.Errorf("live heartbeat: %v %v", response, err)
		}
		if _, err := probe.liveState(ctx, phase); err != nil {
			return err
		}
	} else {
		if code != codes.NotFound || heartbeatStatus.Message() != consts.ErrActivityTaskNotFound.Error() {
			return fmt.Errorf("expected attempt-two token rejection, got %s (%T): %v", code, err, err)
		}
		after, err := probe.persistedActivity(ctx)
		if err != nil || !proto.Equal(before, after) {
			return fmt.Errorf("rejected heartbeat changed state: %v %v", after, err)
		}
	}
	byID, err := probe.api.RecordActivityTaskHeartbeatById(ctx, &ws.RecordActivityTaskHeartbeatByIdRequest{
		Namespace: probe.env.Namespace, WorkflowId: probe.id, RunId: probe.runID, ActivityId: "a", Identity: "live", Details: progressPayload(phase + "-id"),
	})
	if err != nil || !byID.GetActivityPaused() || !byID.GetActivityReset() || byID.GetCancelRequested() {
		return fmt.Errorf("live by-ID heartbeat: %v %v", byID, err)
	}
	if _, err := probe.liveState(ctx, phase+"-id"); err != nil {
		return err
	}
	fmt.Printf("live reset phase=%s attempt=%d token=%s by-ID=OK paused=true reset=true cancel=false\n", phase, probe.attempt, code)
	return nil
}

func (probe *liveResetProbe) finishLive(ctx context.Context, owner string) error {
	close(probe.release)
	want := "worker"
	completion := "OK"
	if probe.attempt == 2 {
		select {
		case <-probe.pending:
		case <-ctx.Done():
			return ctx.Err()
		}
		before, err := probe.persistedActivity(ctx)
		if err != nil {
			return err
		}
		err = probe.env.Client.CompleteActivity(ctx, probe.token, "rejected", nil)
		completionStatus := serviceerror.ToStatus(err)
		if completionStatus.Code() != codes.NotFound || completionStatus.Message() != consts.ErrActivityTaskNotFound.Error() {
			return fmt.Errorf("expected attempt-two completion rejection, got %s (%T): %v", completionStatus.Code(), err, err)
		}
		after, err := probe.persistedActivity(ctx)
		if err != nil || !proto.Equal(before, after) {
			return fmt.Errorf("rejected completion changed state: %v %v", after, err)
		}
		completion = "NotFound"
		want = "by-ID"
		if err := probe.env.Client.CompleteActivityByID(ctx, probe.env.Namespace, probe.id, probe.runID, "a", want, nil); err != nil {
			return err
		}
	}
	var result string
	if err := probe.run.Get(ctx, &result); err != nil || result != want || probe.starts.Load() != probe.attempt {
		return fmt.Errorf("live completion result=%q starts=%d: %v", result, probe.starts.Load(), err)
	}
	events, err := probe.history(ctx, probe.runID)
	if err != nil {
		return err
	}
	var starts, completions int
	for _, event := range events {
		switch event.GetEventType() {
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
			starts++
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
			completions++
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED, enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
			return fmt.Errorf("unexpected terminal activity event: %v", event)
		}
	}
	if starts != 1 || completions != 1 {
		return fmt.Errorf("unexpected activity history starts=%d completions=%d", starts, completions)
	}
	fmt.Printf("live reset owner=%s attempt=%d token-completion=%s result=%s handlers=%d completions=1\n", owner, probe.attempt, completion, result, probe.starts.Load())
	return nil
}
