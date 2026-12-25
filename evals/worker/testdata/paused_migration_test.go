// Overlaid into cmd/evals. Only the migration RPC crosses the fault injector.
package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/historyservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

type lostMigrationReply struct {
	schedulerpb.UnimplementedSchedulerServiceServer
	target schedulerpb.SchedulerServiceClient
	mu     sync.Mutex
	calls  []codes.Code
}

func (p *lostMigrationReply) CreateFromMigrationState(ctx context.Context, req *schedulerpb.CreateFromMigrationStateRequest) (*schedulerpb.CreateFromMigrationStateResponse, error) {
	resp, err := p.target.CreateFromMigrationState(ctx, req)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, status.Code(err))
	if len(p.calls) == 1 && err == nil {
		return nil, status.Error(codes.Unavailable, "eval: lost committed migration reply")
	}
	return resp, err
}

func TestPausedMigrationWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}, Impl: impl, Env: serverEnv, LogDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	env, err := scenarios.Setup(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: env.Namespace, Identity: goScheduler, DataConverter: sdk.PreferProtoDataConverter})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	ns, err := cli.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	for _, history := range []string{cluster.Go, cluster.Rust} {
		for _, owner := range []string{cluster.Go, cluster.Rust} {
			t.Run("history-"+history+"/worker-"+owner, func(t *testing.T) {
				runPausedMigration(t, ctx, env, cli, ns.NamespaceInfo.Id, history, owner)
			})
		}
	}
}

func runPausedMigration(t *testing.T, ctx context.Context, env *scenarios.Env, cli client.Client, ns, history, owner string) {
	t.Setenv("EVAL_SCHEDULE_MIGRATION", "1")
	id := "paused-" + uuid.NewString()
	queue := "migration-" + id
	legacyID := "legacy-" + id
	dial := func(address string) *grpc.ClientConn {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	historyConn := dial("127.0.0.1:7234")
	probe := &lostMigrationReply{target: schedulerpb.NewSchedulerServiceClient(historyConn)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	schedulerpb.RegisterSchedulerServiceServer(server, probe)
	go server.Serve(listener)
	defer server.Stop()
	addr := listener.Addr().String()
	activities := scheduler.ActivitiesForEval(env.Namespace, ns, cli.WorkflowService(), historyservice.NewHistoryServiceClient(historyConn))
	activities.SchedulerClient = scheduler.SchedulerForEval(dial(addr))
	startGo := func() func() {
		w := worker.New(cli, queue, worker.Options{Identity: goScheduler})
		w.RegisterWorkflowWithOptions(scheduler.SchedulerWorkflow, workflow.RegisterOptions{Name: scheduler.WorkflowType})
		w.RegisterActivity(activities.MigrateScheduleToChasm)
		w.RegisterActivity(activities.StartWorkflow)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		return w.Stop
	}
	command := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Getenv("SCHEDULER_WORKER"), args...)
		cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS=http://"+cluster.FrontendAddress, "HISTORY_ADDRESS=http://127.0.0.1:7234", "EVAL_MIGRATION_ADDRESS=http://"+addr, "TEMPORAL_NAMESPACE="+env.Namespace, "TEMPORAL_NAMESPACE_ID="+ns, "TASK_QUEUE="+queue, "TEMPORAL_IDENTITY="+rustScheduler)
		return cmd
	}
	stop := startGo()
	defer func() {
		if stop != nil {
			stop()
		}
	}()
	spec := &schedulepb.Schedule{
		Spec:     &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(5 * time.Second)}}},
		State:    &schedulepb.ScheduleState{Paused: true, Notes: "keep original"},
		Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP},
		Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
			WorkflowId: id + "-target", WorkflowType: &commonpb.WorkflowType{Name: "takeoverTarget"}, TaskQueue: &taskqueuepb.TaskQueue{Name: queue + "-targets"},
		}}},
	}
	legacy, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: legacyID, TaskQueue: queue, Memo: map[string]interface{}{"team": "scheduler-owner"}}, scheduler.WorkflowType, &schedulespb.StartScheduleArgs{State: &schedulespb.InternalState{Namespace: env.Namespace, NamespaceId: ns, ScheduleId: id}, Schedule: spec})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cli.QueryWorkflow(ctx, legacyID, legacy.GetRunID(), scheduler.QueryNameDescribe); err != nil {
		t.Fatal(err)
	}
	stop()
	stop = nil
	if err := env.Cluster.SwapHistory(ctx, history); err != nil {
		t.Fatal(err)
	}
	// Membership can converge before Frontend reconnects to History. Probe
	// the exact V1 run through Frontend without replaying a migration signal.
	ready, cancelReady := context.WithTimeout(ctx, 20*time.Second)
	defer cancelReady()
	if _, err := cli.DescribeWorkflowExecution(ready, legacyID, legacy.GetRunID()); err != nil {
		t.Fatalf("read V1 through Frontend after History swap: %v", err)
	}
	signal := func() {
		if out, err := command("--migrate", legacyID, legacy.GetRunID()).CombinedOutput(); err != nil {
			t.Fatalf("official SDK migration signal: %v %s", err, out)
		}
	}
	signal()
	if owner == cluster.Go {
		stop = startGo()
	} else {
		cmd := command()
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		stop = func() {
			_ = cmd.Process.Signal(os.Interrupt)
			if err := cmd.Wait(); err != nil {
				t.Errorf("scheduler worker: %v", err)
			}
		}
	}
	wait, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	events := cli.GetWorkflowHistory(wait, legacyID, legacy.GetRunID(), true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	completedBy := ""
	markers := 0
	for events.HasNext() {
		e, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if a := e.GetWorkflowTaskFailedEventAttributes(); a != nil {
			t.Fatalf("failed migration task: %v", a)
		}
		if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
			completedBy = a.Identity
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			t.Fatalf("unexpected scheduled activity: %v", a)
		}
		if marker := e.GetMarkerRecordedEventAttributes(); marker.GetMarkerName() == "LocalActivity" {
			var data struct{ ActivityType string }
			if err := sdk.PreferProtoDataConverter.FromPayloads(marker.Details["data"], &data); err != nil {
				t.Fatal(err)
			}
			if data.ActivityType != "MigrateScheduleToChasm" {
				continue
			}
			markers++
			if completedBy != owner+"-scheduler" || (markers == 1) != (marker.Failure != nil) {
				t.Fatalf("migration marker %d by %s: %v", markers, completedBy, marker.Failure)
			}
			if markers == 1 {
				signal()
			}
		}
	}
	if err := legacy.Get(wait, nil); err != nil {
		t.Fatal(err)
	}
	stop()
	stop = nil
	probe.mu.Lock()
	calls := append([]codes.Code(nil), probe.calls...)
	probe.mu.Unlock()
	if markers != 2 || len(calls) != 2 || calls[0] != codes.OK || calls[1] != codes.AlreadyExists {
		t.Fatalf("markers=%d History outcomes=%v", markers, calls)
	}
	var rid string
	for phase, next := range []string{"", history, cluster.Go} {
		if next != "" {
			if err := env.Cluster.SwapHistory(ctx, next); err != nil {
				t.Fatal(err)
			}
		}
		current, err := scenarios.VerifyWorkerMigration(ctx, env, ns, id)
		if err != nil {
			t.Fatalf("phase %d: %v", phase, err)
		}
		if phase > 0 && current != rid {
			t.Fatalf("migration changed runs: %s to %s", rid, current)
		}
		rid = current
	}
	result, err := probe.target.DescribeSchedule(ctx, &schedulerpb.DescribeScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.DescribeScheduleRequest{Namespace: env.Namespace, ScheduleId: id}})
	if err != nil {
		t.Fatal(err)
	}
	d := result.GetFrontendResponse()
	if !d.GetSchedule().GetState().GetPaused() || d.GetSchedule().GetState().GetNotes() != "keep original" || d.GetInfo().GetActionCount() != 0 || len(d.GetInfo().GetRunningWorkflows()) != 0 {
		t.Fatalf("Go takeover: %v", d)
	}
	t.Logf("worker=%s history=%s committed %s once, retried after lost reply, listed across restart and Go takeover with no target starts", owner, history, rid)
}
