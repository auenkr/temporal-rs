// Overlaid into the eval command to reuse its server configuration.
package main

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/dummy"
	"go.temporal.io/server/service/worker/workerdeployment"
)

const goQueue = "eval-go-drainage"
const rustQueue = "eval-rust-drainage"

func compareDrainage(ctx workflow.Context) ([]*deploymentpb.VersionDrainageInfo, error) {
	version := &deploymentspb.WorkerDeploymentVersion{DeploymentName: "demo", BuildId: "1.2.3"}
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
		HostPort: cluster.FrontendAddress, Namespace: env.Namespace, DataConverter: sdk.PreferProtoDataConverter,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	w := worker.New(cli, goQueue, worker.Options{})
	w.RegisterWorkflow(compareDrainage)
	w.RegisterWorkflowWithOptions(dummy.DummyWorkflow, workflow.RegisterOptions{Name: dummy.DummyWFTypeName})
	w.RegisterActivity(workerdeployment.DrainageForEval(env.Namespace, cli).GetVersionDrainageStatus)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	rust := exec.CommandContext(ctx, os.Getenv("DRAINAGE_WORKER"))
	rust.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "TEMPORAL_NAMESPACE="+env.Namespace, "DRAINAGE_QUEUE="+rustQueue)
	rust.Stdout, rust.Stderr = os.Stdout, os.Stderr
	if err := rust.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rust.Process.Signal(os.Interrupt); err != nil {
			t.Error(err)
		}
		if err := rust.Wait(); err != nil {
			t.Error(err)
		}
	}()
	started := time.Now()
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: goQueue, ID: "eval-drainage"}, compareDrainage)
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
		if info.GetStatus() != enumspb.VERSION_DRAINAGE_STATUS_DRAINED || info.GetLastChangedTime() != nil || !info.GetLastCheckedTime().IsValid() || info.GetLastCheckedTime().AsTime().Before(started) || info.GetLastCheckedTime().AsTime().After(time.Now()) {
			t.Fatalf("result %d: %v", i, info)
		}
	}
	for _, queue := range []string{goQueue, rustQueue} {
		t.Run(queue, func(t *testing.T) {
			verifyReservation(t, ctx, cli, queue)
		})
	}
}

// Observe the timer in real server history. Cancel after it is committed so we can
// compare the full cancellation path without sleeping for the reservation interval.
func verifyReservation(t *testing.T, ctx context.Context, cli client.Client, queue string) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: "reservation-" + queue, TaskQueue: queue,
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
	if err := cli.CancelWorkflow(ctx, run.GetID(), run.GetRunID()); err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); !temporal.IsCanceledError(err) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}
