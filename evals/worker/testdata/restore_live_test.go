package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/sdk"
	restore "go.temporal.io/server/service/worker/restorenamespace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Swap only the Worker against the same three Rust services, using fresh stores.
func TestRestoreWorkerCLI(t *testing.T) {
	impl := os.Getenv("RESTORE_IMPL")
	store := "temporal_restore_eval"
	if impl == cluster.Go {
		store += "_go"
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || (impl != cluster.Go && impl != cluster.Rust) || os.Getenv("DBNAME") != store || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires an isolated Actions database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	ns := "evals-restore-" + uuid.NewString()
	target := ns + "-target"
	env, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_RESTORE_EVAL=1", "GITHUB_ACTIONS=true")
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	services := map[string]string{"frontend": cluster.Rust, "history": cluster.Rust, "matching": cluster.Rust, "worker": impl}
	logs := t.TempDir()
	defer func() {
		if t.Failed() {
			entries, _ := os.ReadDir(logs)
			for _, entry := range entries {
				data, _ := os.ReadFile(logs + "/" + entry.Name())
				t.Logf("%s: %s", entry.Name(), data[max(0, len(data)-3000):])
			}
		}
	}()
	c, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: services, Env: env, LogDir: logs})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	for service, binary := range services {
		serviceProcess(t, c, service, binaries[binary])
	}
	owner := fmt.Sprintf("temporal-system@rust-global-%d@%s", c.PIDs()["worker"], ns)
	dial := func(name string) client.Client {
		cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: name, DataConverter: sdk.PreferProtoDataConverter})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cli.Close)
		return cli
	}
	data := dial(target)
	svc := data.WorkflowService()
	for _, name := range []string{ns, target} {
		if _, err := svc.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)}); err != nil {
			t.Fatal(err)
		}
		for {
			if _, err := svc.CountWorkflowExecutions(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: name}); err == nil {
				break
			} else if ctx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	seed, err := data.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "restore-seed", TaskQueue: "unpolled-seed"}, "seed")
	if err != nil {
		t.Fatal(err)
	}
	for {
		count, err := data.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: target})
		if err != nil {
			t.Fatal(err)
		}
		if count.Count == 1 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	admin := adminservice.NewAdminServiceClient(conn)
	get := func() *adminservice.GetNamespaceResponse {
		r, err := admin.GetNamespace(ctx, &adminservice.GetNamespaceRequest{Attributes: &adminservice.GetNamespaceRequest_Namespace{Namespace: target}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if _, err := data.OperatorService().RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: target}); err != nil {
		t.Fatal(err)
	}
	record := get()
	id := record.GetRestoreInfo().GetRestoreId()
	if id == "" {
		t.Fatal("operator did not persist restore")
	}
	wid := restore.WorkflowID(record.Info.Id, id)
	system := dial("temporal-system")
	cli := system
	run := system.GetWorkflow(ctx, wid, "")
	if impl == cluster.Rust {
		// The operator dispatches to temporal-system. Copy its exact job into
		// the isolated Worker namespace without polling any shared queue.
		it := system.GetWorkflowHistory(ctx, wid, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		if !it.HasNext() {
			t.Fatal("missing operator history")
		}
		event, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		start := event.GetWorkflowExecutionStartedEventAttributes()
		var job restore.RestoreJobInput
		if err := sdk.PreferProtoDataConverter.FromPayloads(start.GetInput(), &job); err != nil || job.NamespaceID != record.Info.Id || job.RestoreID != id || job.RestoreVersion != record.ConfigVersion || start.GetWorkflowType().GetName() != restore.WorkflowName || start.GetTaskQueue().GetName() != primitives.DefaultWorkerTaskQueue {
			t.Fatalf("operator job %+v %v", job, err)
		}
		cli = dial(ns)
		run, err = cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: wid, TaskQueue: primitives.DefaultWorkerTaskQueue}, restore.WorkflowName, job)
		if err != nil {
			t.Fatal(err)
		}
	}
	var stats restore.RefreshStats
	if err := run.Get(ctx, &stats); err != nil || stats.ProcessedCount != 1 || stats.TotalEstimate != 1 || stats.SkippedCount != 0 || stats.RefreshStartTime.IsZero() {
		t.Fatalf("restore result %+v %v", stats, err)
	}
	closed := get().GetRestoreInfo()
	if closed.GetRestoreId() != id || closed.GetState() != enumspb.NAMESPACE_RESTORE_STATE_COMPLETED || closed.GetCloseTime() == nil {
		t.Fatalf("restore did not close: %v", closed)
	}
	var activities []string
	starts, tasks := 0, 0
	it := cli.GetWorkflowHistory(ctx, wid, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		e, err := it.Next()
		if err != nil || e.GetWorkflowTaskFailedEventAttributes() != nil {
			t.Fatalf("history %v %v", e, err)
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			activities = append(activities, a.ActivityType.Name)
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			if a.Identity == "" || (impl == cluster.Rust && a.Identity != owner) {
				t.Fatal(a)
			}
			starts++
		}
		if w := e.GetWorkflowTaskCompletedEventAttributes(); w != nil {
			if w.Identity == "" || (impl == cluster.Rust && w.Identity != owner) {
				t.Fatal(w)
			}
			tasks++
		}
	}
	if tasks < 3 || starts != 2 || !slices.Equal(activities, []string{restore.RefreshExecutionsActivityName, restore.CompleteRestoreActivityName}) {
		t.Fatalf("tasks %d starts %d activities %v", tasks, starts, activities)
	}
	if impl == cluster.Rust {
		for _, kind := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
			q, err := svc.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: "temporal-system", TaskQueue: &taskqueuepb.TaskQueue{Name: primitives.DefaultWorkerTaskQueue}, TaskQueueType: kind})
			if err != nil || len(q.Pollers) != 0 {
				t.Fatalf("unexpected system polling %v %v", q, err)
			}
		}
		if err := system.TerminateWorkflow(ctx, wid, "", "isolated restore complete"); err != nil {
			t.Fatal(err)
		}
	}
	if err := data.TerminateWorkflow(ctx, seed.GetID(), seed.GetRunID(), "restore test complete"); err != nil {
		t.Fatal(err)
	}
	t.Logf("restore owner %s processed=1 skipped=0 completed %v", impl, activities)
}
