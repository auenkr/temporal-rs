package scenarios

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/proto"
)

var HistoryActivitySDKCause = Scenario{Name: "history_activity_sdk_cause", Once: true, Run: runSDKCause}

type sdkCauseProbe struct {
	pausedRetry
	mode       string
	run        client.WorkflowRun
	started    chan struct{}
	beat       chan struct{}
	observed   chan error
	finish     chan struct{}
	stop       chan struct{}
	starts     atomic.Int32
	checkpoint *persistence.ActivityInfo
}

func runSDKCause(ctx context.Context, env *Env) error {
	api := env.Client.WorkflowService()
	ns, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var paused []*sdkCauseProbe
	for _, mode := range []string{"reset", "pause", "both"} {
		probe := &sdkCauseProbe{
			mode: mode, started: make(chan struct{}), beat: make(chan struct{}), observed: make(chan error, 1),
			finish: make(chan struct{}), stop: make(chan struct{}),
		}
		probe.api = api
		probe.resetWorkflow = resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "cause-" + uuid.NewString()}
		poller := worker.New(env.Client, probe.queue, worker.Options{})
		poller.RegisterWorkflow(liveResetWorkflow)
		poller.RegisterActivityWithOptions(probe.handle, activity.RegisterOptions{Name: "live-reset"})
		if err := poller.Start(); err != nil {
			return err
		}
		defer poller.Stop()
		defer close(probe.stop)
		probe.run, err = env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: probe.id, TaskQueue: probe.queue}, liveResetWorkflow)
		if err != nil {
			return err
		}
		probe.runID = probe.run.GetRunID()
		if err := probe.observe(ctx); err != nil {
			return fmt.Errorf("%s: %w", mode, err)
		}
		if mode == "reset" {
			if err := probe.complete(ctx); err != nil {
				return err
			}
		} else {
			paused = append(paused, probe)
		}
	}
	if err := paused[0].swapHistory(ctx, "go"); err != nil {
		return err
	}
	for _, probe := range paused {
		info, err := probe.persistedActivity(ctx)
		if err != nil || !proto.Equal(probe.checkpoint, info) || probe.starts.Load() != 1 {
			return fmt.Errorf("%s changed before unpause: %v %v", probe.mode, info, err)
		}
		fmt.Printf("sdk cause mode=%s takeover=go paused=true attempt=2 unchanged=true\n", probe.mode)
	}
	for _, probe := range paused {
		if err := probe.unpause(ctx, false); err != nil {
			return err
		}
		if err := probe.complete(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (probe *sdkCauseProbe) handle(ctx context.Context) (string, error) {
	invocation := probe.starts.Add(1)
	if activity.GetInfo(ctx).Attempt != invocation || invocation > 2 {
		return "", fmt.Errorf("unexpected SDK invocation %d attempt %d", invocation, activity.GetInfo(ctx).Attempt)
	}
	if invocation == 1 {
		close(probe.started)
		select {
		case <-probe.beat:
		case <-probe.stop:
			return "", activity.ErrResultPending
		case <-ctx.Done():
			return "", ctx.Err()
		}
		activity.RecordHeartbeat(ctx, probe.mode)
		select {
		case <-ctx.Done():
			cause := context.Cause(ctx)
			if ctx.Err() != context.Canceled {
				cause = fmt.Errorf("unexpected context status: %v", ctx.Err())
			}
			probe.observed <- cause
			return "", cause
		case <-probe.stop:
			return "", activity.ErrResultPending
		}
	}
	var value string
	if err := activity.GetHeartbeatDetails(ctx, &value); err != nil {
		return "", err
	}
	select {
	case <-probe.finish:
		return fmt.Sprintf("%d:%s", activity.GetInfo(ctx).Attempt, value), nil
	case <-probe.stop:
		return "", activity.ErrResultPending
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (probe *sdkCauseProbe) observe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()
	select {
	case <-probe.started:
	case <-ctx.Done():
		return ctx.Err()
	}
	paused := probe.mode != "reset"
	reset := probe.mode != "pause"
	want := activity.ErrActivityReset
	if paused {
		want = activity.ErrActivityPaused
		if _, err := probe.api.PauseActivity(ctx, &ws.PauseActivityRequest{
			Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "cause", RequestId: uuid.NewString(),
			Activity: &ws.PauseActivityRequest_Id{Id: "a"},
		}); err != nil {
			return err
		}
	}
	if reset {
		if _, err := probe.api.ResetActivity(ctx, &ws.ResetActivityRequest{
			Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "cause", KeepPaused: paused,
			Activity: &ws.ResetActivityRequest_Id{Id: "a"},
		}); err != nil {
			return err
		}
	}
	info, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if info.GetStartedEventId() == common.EmptyEventID || info.GetAttempt() != 1 || info.GetPaused() != paused || info.GetActivityReset() != reset || info.GetLastHeartbeatDetails() != nil {
		return fmt.Errorf("unexpected state before first heartbeat: %v", info)
	}
	close(probe.beat)
	select {
	case cause := <-probe.observed:
		if !errors.Is(cause, want) {
			return fmt.Errorf("heartbeat cause %v, want %v", cause, want)
		}
	case <-ctx.Done():
		return fmt.Errorf("waiting for heartbeat cancellation: %w", ctx.Err())
	}
	if err := eventually(ctx, 20*time.Second, func() error {
		info, err := probe.persistedActivity(ctx)
		if err != nil {
			return err
		}
		var value string
		if info.GetAttempt() != 2 || info.GetPaused() != paused || info.GetRetryLastFailure().GetMessage() != want.Error() ||
			info.GetLastHeartbeatUpdateTime() == nil || (paused && info.GetStartedEventId() != common.EmptyEventID) ||
			converter.GetDefaultDataConverter().FromPayloads(info.GetLastHeartbeatDetails(), &value) != nil || value != probe.mode {
			return fmt.Errorf("expected retry with cause and progress: %v", info)
		}
		probe.checkpoint = info
		return nil
	}); err != nil {
		return err
	}
	fmt.Printf("sdk cause mode=%s canceled=true cause=%q stored=true attempt=2\n", probe.mode, want.Error())
	return nil
}

func (probe *sdkCauseProbe) complete(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	close(probe.finish)
	var result string
	if err := probe.run.Get(ctx, &result); err != nil || result != "2:"+probe.mode || probe.starts.Load() != 2 {
		return fmt.Errorf("%s result=%q handlers=%d: %v", probe.mode, result, probe.starts.Load(), err)
	}
	events, err := probe.history(ctx, probe.runID)
	if err != nil {
		return err
	}
	completed := 0
	for _, event := range events {
		switch event.GetEventType() {
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
			completed++
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED, enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
			return fmt.Errorf("unexpected terminal event: %v", event)
		}
	}
	if completed != 1 {
		return fmt.Errorf("%s activity completions=%d", probe.mode, completed)
	}
	fmt.Printf("sdk cause mode=%s handlers=2 result=%s completed=true\n", probe.mode, result)
	return nil
}
