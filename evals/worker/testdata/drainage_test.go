// Overlaid into the eval command to reuse its server configuration.
package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/worker/dummy"
	"go.temporal.io/server/service/worker/workerdeployment"
	"google.golang.org/protobuf/proto"
)

const goQueue = "eval-go-drainage"
const rustQueue = "eval-rust-drainage"
const identity = "temporal-system@eval@worker"

func compareDrainage(ctx workflow.Context, version *deploymentspb.WorkerDeploymentVersion) ([]*deploymentpb.VersionDrainageInfo, error) {
	var results []*deploymentpb.VersionDrainageInfo
	for _, queue := range []string{goQueue, rustQueue} {
		act := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			TaskQueue: queue, StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: 45 * time.Second,
		})
		var info deploymentpb.VersionDrainageInfo
		if err := workflow.ExecuteActivity(act, "GetVersionDrainageStatus", version).Get(ctx, &info); err != nil {
			return nil, err
		}
		results = append(results, &info)
	}
	return results, nil
}

func pinnedExecution(ctx workflow.Context) error {
	return workflow.Sleep(ctx, time.Hour)
}

func awaitVisibleCount(t *testing.T, ctx context.Context, cli client.Client, namespace string, expected int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	const query = "TemporalWorkerDeploymentVersion = 'demo:1.2.3' AND TemporalWorkflowVersioningBehavior = 'Pinned' AND ExecutionStatus = 'Running'"
	for {
		response, err := cli.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: namespace, Query: query})
		if err != nil {
			t.Fatal(err)
		}
		if response.Count == expected {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("visibility count %d, wanted %d", response.Count, expected)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func TestDeploymentDrainage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER")},
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	env, err := scenarios.Setup(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	cli, err := client.DialContext(ctx, client.Options{
		HostPort: cluster.FrontendAddress, Namespace: env.Namespace, Identity: identity, DataConverter: sdk.PreferProtoDataConverter,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	startGo := func(t *testing.T) func() {
		w := worker.New(cli, goQueue, worker.Options{Identity: identity})
		w.RegisterWorkflow(compareDrainage)
		w.RegisterWorkflowWithOptions(dummy.DummyWorkflow, workflow.RegisterOptions{Name: dummy.DummyWFTypeName})
		w.RegisterActivity(workerdeployment.DrainageForEval(env.Namespace, cli).GetVersionDrainageStatus)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		return w.Stop
	}
	startRust := func(t *testing.T) func() {
		rust := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"))
		rust.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "TEMPORAL_NAMESPACE="+env.Namespace, "DRAINAGE_QUEUE="+rustQueue, "TEMPORAL_IDENTITY="+identity)
		rust.Stdout, rust.Stderr = os.Stdout, os.Stderr
		if err := rust.Start(); err != nil {
			t.Fatal(err)
		}
		return func() {
			if err := rust.Process.Signal(os.Interrupt); err != nil {
				t.Error(err)
			}
			if err := rust.Wait(); err != nil {
				t.Error(err)
			}
		}
	}
	start := map[string]func(*testing.T) func(){goQueue: startGo, rustQueue: startRust}
	stop := make(map[string]func())
	for _, queue := range []string{goQueue, rustQueue} {
		stop[queue] = start[queue](t)
		defer func() {
			if stop[queue] != nil {
				stop[queue]()
			}
		}()
	}
	t.Run("visibility", func(t *testing.T) {
		version := worker.WorkerDeploymentVersion{DeploymentName: "demo", BuildID: "1.2.3"}
		const queue = "eval-versioned-worker"
		pinned := worker.New(cli, queue, worker.Options{DeploymentOptions: worker.DeploymentOptions{
			UseVersioning: true, Version: version, DefaultVersioningBehavior: workflow.VersioningBehaviorPinned,
		}})
		pinned.RegisterWorkflow(pinnedExecution)
		if err := pinned.Start(); err != nil {
			t.Fatal(err)
		}
		defer pinned.Stop()
		// Worker.Start returns before matching processes its first versioned poll.
		// Retry only that specific registration race, always with the same workflow ID.
		startCtx, stopStart := context.WithTimeout(ctx, time.Minute)
		defer stopStart()
		var target client.WorkflowRun
		for {
			var startErr error
			target, startErr = cli.ExecuteWorkflow(startCtx, client.StartWorkflowOptions{
				ID: "pinned-execution", TaskQueue: queue, VersioningOverride: &client.PinnedVersioningOverride{Version: version},
			}, pinnedExecution)
			if startErr == nil {
				break
			}
			if !strings.Contains(startErr.Error(), worker_versioning.ErrPinnedVersionNotInTaskQueueSubstring) {
				t.Fatal(startErr)
			}
			select {
			case <-startCtx.Done():
				t.Fatalf("versioned worker did not register: %v", startErr)
			case <-time.After(200 * time.Millisecond):
			}
		}
		awaitVisibleCount(t, ctx, cli, env.Namespace, 1)
		verifyDrainage(t, ctx, cli, "active", "demo", enumspb.VERSION_DRAINAGE_STATUS_DRAINING)
		verifyDrainage(t, ctx, cli, "absent", "missing", enumspb.VERSION_DRAINAGE_STATUS_DRAINED)
		if err := cli.CancelWorkflow(ctx, target.GetID(), target.GetRunID()); err != nil {
			t.Fatal(err)
		}
		if err := target.Get(ctx, nil); !temporal.IsCanceledError(err) {
			t.Fatalf("expected canceled pinned workflow, got %v", err)
		}
		awaitVisibleCount(t, ctx, cli, env.Namespace, 0)
		verifyDrainage(t, ctx, cli, "closed", "demo", enumspb.VERSION_DRAINAGE_STATUS_DRAINED)
	})
	for _, suffix := range []string{"", "-restart"} {
		timers := make(map[string]timerEvents)
		for _, queue := range []string{goQueue, rustQueue} {
			t.Run(queue+suffix, func(t *testing.T) {
				restart := func() {
					if suffix == "" {
						return
					}
					stop[queue]()
					stop[queue] = nil
					stop[queue] = start[queue](t)
				}
				timers[queue] = verifyReservation(t, ctx, cli, queue, suffix, restart)
			})
		}
		goEvents, rustEvents := timers[goQueue], timers[rustQueue]
		if !proto.Equal(goEvents.started, rustEvents.started) || !proto.Equal(goEvents.canceled, rustEvents.canceled) {
			t.Errorf("timer attributes%s differ: Go started=%v canceled=%v, Rust started=%v canceled=%v", suffix, goEvents.started, goEvents.canceled, rustEvents.started, rustEvents.canceled)
		}
	}
}

func verifyDrainage(t *testing.T, ctx context.Context, cli client.Client, label, name string, expected enumspb.VersionDrainageStatus) {
	t.Helper()
	started := time.Now()
	version := &deploymentspb.WorkerDeploymentVersion{DeploymentName: name, BuildId: "1.2.3"}
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: goQueue, ID: "eval-drainage-" + label}, compareDrainage, version)
	if err != nil {
		t.Fatal(err)
	}
	var results []*deploymentpb.VersionDrainageInfo
	if err := run.Get(ctx, &results); err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("expected two activity results, got %d", len(results))
	}
	for i, info := range results {
		if info.GetStatus() != expected || info.GetLastChangedTime() != nil || !info.GetLastCheckedTime().IsValid() || info.GetLastCheckedTime().AsTime().Before(started) || info.GetLastCheckedTime().AsTime().After(time.Now()) {
			t.Fatalf("%s result %d: %v, wanted %v", label, i, info, expected)
		}
	}
	t.Logf("%s Go and Rust both reported %v", label, expected)
}

// Observe the timer in real server history. Cancel after it is committed so we can
// compare the full cancellation path without sleeping for the reservation interval.
type timerEvents struct {
	started  *historypb.TimerStartedEventAttributes
	canceled *historypb.TimerCanceledEventAttributes
}

func verifyReservation(t *testing.T, ctx context.Context, cli client.Client, queue, suffix string, restart func()) timerEvents {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: "reservation-" + queue + suffix, TaskQueue: queue,
	}, dummy.DummyWFTypeName)
	if err != nil {
		t.Fatal(err)
	}
	history := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	started := false
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			t.Fatal(err)
		}
		if timer := event.GetTimerStartedEventAttributes(); timer != nil {
			if timer.StartToFireTimeout.AsDuration() != 15*time.Minute {
				t.Fatalf("timer: %v", timer)
			}
			started = true
			break
		}
		if failed := event.GetWorkflowTaskFailedEventAttributes(); failed != nil {
			t.Fatalf("workflow task failed: %v", failed)
		}
	}
	if !started {
		t.Fatal("missing schedule reservation timer")
	}
	restart()
	if err := cli.CancelWorkflow(ctx, run.GetID(), run.GetRunID()); err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); !temporal.IsCanceledError(err) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	events := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	full := &historypb.History{}
	var timers timerEvents
	for events.HasNext() {
		event, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		full.Events = append(full.Events, event)
		if timer := event.GetTimerStartedEventAttributes(); timer != nil {
			t.Logf("TimerStarted event %d: %v", event.EventId, timer)
			timers.started = timer
		}
		if timer := event.GetTimerCanceledEventAttributes(); timer != nil {
			t.Logf("TimerCanceled event %d: %v", event.EventId, timer)
			timers.canceled = timer
		}
	}
	if timers.started == nil || timers.canceled == nil {
		t.Error("missing timer events")
	}
	if len(full.Events) == 0 || full.Events[len(full.Events)-1].GetWorkflowExecutionCanceledEventAttributes() == nil {
		t.Fatal("expected complete, canceled workflow history")
	}
	encoded, err := proto.Marshal(full)
	if err != nil {
		t.Fatal(err)
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(dummy.DummyWorkflow, workflow.RegisterOptions{Name: dummy.DummyWFTypeName})
	if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), full); err != nil {
		t.Errorf("Go replay: %v", err)
	} else {
		t.Logf("Go replayed %d events from %s", len(full.Events), queue)
	}
	replay := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"), "--replay-reservation")
	replay.Stdin = bytes.NewReader(encoded)
	if output, err := replay.CombinedOutput(); err != nil {
		t.Errorf("Rust replay: %v: %s", err, output)
	} else {
		t.Logf("Rust replayed %d events from %s", len(full.Events), queue)
	}
	return timers
}
