//go:build migrationpoll

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const migrationEmit = "EmitNamespaceMigrationWorkflowLifecycle"

func TestMigrationPoll(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "migration_poll" {
		t.Skip("isolated migration service")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_migration_poll" {
		t.Fatal("requires disposable Actions PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	t.Cleanup(cancel)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ns := "evals-migration-" + uuid.NewString()
	target := "evals-migration-data-" + uuid.NewString()
	var targetID string
	dir := os.Getenv("RESULTS")
	cfg := filepath.Join(dir, "non-eager.yaml")
	must(os.WriteFile(cfg, []byte("worker.minHeartbeatTimeout:\n  - value: 120s\nworker.enableDurableWorkerHeartbeats:\n  - value: true\nhistory.enableTransitionHistory:\n  - value: true\nsystem.clusterMetadataRefreshInterval:\n  - value: 1s\nsystem.enableActivityEagerExecution:\n  - value: false\n"), 0600))
	t.Setenv("DYNAMIC_CONFIG", cfg)
	env, err := serverEnvironment()
	must(err)
	env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_MOCK=1")
	lag, statusClient, port := startLagReader(t)
	env = append(env, "TEMPORAL_WORKER_MIGRATION_STATUS_PORT="+port)
	impl := map[string]string{"frontend": cluster.Go, "matching": cluster.Go, "history": cluster.Go, "worker": cluster.Rust}
	seedTargetClusters(t, ctx)
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: dir, Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	must(err)
	t.Cleanup(c.Kill)
	pids := c.PIDs()
	for svc, kind := range impl {
		path, err := verifiedExecutable(pids[svc], kind)
		must(err)
		t.Logf("service=%s pid=%d exe=%s", svc, pids[svc], path)
	}
	var probes []targetProbe
	var stopGo func()
	for _, kind := range []string{cluster.Go, cluster.Rust} {
		name := ns
		owner := fmt.Sprintf("temporal-system@rust-global-%d@%s", pids["worker"], ns)
		if kind == cluster.Go {
			name += "-control"
			owner = "mock-go-control"
		}
		cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: name})
		must(err)
		t.Cleanup(cli.Close)
		_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		must(err)
		for {
			if _, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: name}); err == nil {
				break
			}
			must(ctx.Err())
			time.Sleep(250 * time.Millisecond)
		}
		if kind == cluster.Go {
			w := worker.New(cli, primitives.DefaultWorkerTaskQueue, worker.Options{Identity: owner, DisableEagerActivities: true})
			w.RegisterWorkflowWithOptions(migration.CatchupWorkflow, workflow.RegisterOptions{Name: "catchup"})
			w.RegisterActivityWithOptions(func(context.Context, map[string]any) error { return nil }, activity.RegisterOptions{Name: migrationEmit})
			w.RegisterActivityWithOptions(func(ctx context.Context, p migration.CatchUpParams) error {
				if p.Namespace == name {
					return migration.EvalWaitCatchup(ctx, cli.WorkflowService(), statusClient, p)
				}
				if p.TargetCluster == "retry" && activity.GetInfo(ctx).Attempt == 1 {
					return temporal.NewApplicationError("retry once", "RetryOnce")
				}
				return nil
			}, activity.RegisterOptions{Name: "WaitCatchup"})
			must(w.Start())
			t.Cleanup(w.Stop)
		}
		for _, mode := range []string{"success", "retry"} {
			params := migration.CatchUpParams{Namespace: "mock-tenant", CatchupCluster: "mock-west", TargetCluster: mode}
			// History caps activity timeouts at the workflow timeout. Bound the
			// client separately to observe the full one-hour WaitCatchup option.
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: primitives.DefaultWorkerTaskQueue, WorkflowExecutionTimeout: 2 * time.Hour}, "catchup", params)
			must(err)
			wait, stop := context.WithTimeout(ctx, 90*time.Second)
			err = run.Get(wait, nil)
			stop()
			must(err)
			it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			hist := &history.History{}
			for it.HasNext() {
				e, err := it.Next()
				must(err)
				hist.Events = append(hist.Events, e)
			}
			raw, err := proto.Marshal(hist)
			must(err)
			must(os.WriteFile(filepath.Join(dir, kind+"-"+mode+".pb"), raw, 0600))
			checkCatchup(t, hist, owner, run, params)
			t.Logf("verified owner=%s mode=%s run=%s", owner, mode, run.GetRunID())
		}
		if kind == cluster.Go {
			_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: target, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
			must(err)
			desc, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: target})
			must(err)
			targetID = desc.NamespaceInfo.Id
			if _, err := uuid.Parse(targetID); err != nil {
				t.Fatal(err)
			}
		}
		checkLagReads(t, ctx, cli, kind, owner, dir, name, lag)
		checkDedicatedRoutes(t, ctx, cli, kind, owner, dir, target, targetID, statusClient, &stopGo)
		probes = append(probes, targetProbe{cli, kind, owner, dir, primitives.MigrationShardedActivityTQ})
		queues := []string{primitives.DefaultWorkerTaskQueue, primitives.MigrationActivityTQ, primitives.MigrationShardedActivityTQ}
		for _, q := range queues {
			resp, err := cli.WorkflowService().DescribeTaskQueue(ctx, &ws.DescribeTaskQueueRequest{Namespace: name, TaskQueue: &tq.TaskQueue{Name: q}, TaskQueueType: enums.TASK_QUEUE_TYPE_ACTIVITY})
			must(err)
			found := false
			for _, poller := range resp.Pollers {
				if poller.Identity == owner {
					found = true
				}
			}
			if !found {
				t.Fatalf("missing activity poller %s %s: %v", owner, q, resp.Pollers)
			}
			t.Logf("activity poller owner=%s queue=%s", owner, q)
		}
	}
	checkTargetRefresh(t, ctx, probes)
	for i, p := range probes {
		name := ns
		if i == 0 {
			name += "-control"
		}
		checkLagStop(t, ctx, p, name, lag, statusClient, c, stopGo, port)
	}
}

func checkCatchup(t *testing.T, h *history.History, owner string, run client.WorkflowRun, p migration.CatchUpParams) {
	t.Helper()
	var scheduled, started int64
	var completed, wft, closed int
	for _, e := range h.Events {
		if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
			if a.Identity != owner {
				t.Fatalf("wrong workflow owner %v", a)
			}
			wft++
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			if completed >= 3 || scheduled != 0 || a.TaskQueue.Name != primitives.DefaultWorkerTaskQueue || a.ActivityType.Name != []string{migrationEmit, "WaitCatchup", migrationEmit}[completed] || len(a.Input.Payloads) != 1 {
				t.Fatalf("unexpected schedule %v", a)
			}
			scheduled = e.EventId
			raw := a.Input.Payloads[0].Data
			if completed == 1 {
				var got migration.CatchUpParams
				if json.Unmarshal(raw, &got) != nil || got != p || a.StartToCloseTimeout.AsDuration() != time.Hour || a.HeartbeatTimeout.AsDuration() != 10*time.Second || a.RetryPolicy.InitialInterval.AsDuration() != time.Second || a.RetryPolicy.MaximumInterval.AsDuration() != time.Second {
					t.Fatalf("wrong wait %v", a)
				}
			} else {
				var in struct {
					Phase, Status, Namespace, WorkflowID, RunID, FirstRunID, WorkflowType string
					Input                                                                 map[string]string
				}
				phase, status := "namespace_catchup_started", ""
				if completed == 2 {
					phase, status = "namespace_catchup_finished", "succeeded"
					if p.CatchupCluster == "lag-missing" {
						status = "failed"
					}
				}
				if json.Unmarshal(raw, &in) != nil || in.Phase != phase || in.Status != status || in.Namespace != p.Namespace || in.WorkflowID != run.GetID() || in.RunID != run.GetRunID() || in.FirstRunID != run.GetRunID() || in.WorkflowType != "catchup" || in.Input["catchup_cluster"] != p.CatchupCluster || in.Input["target_cluster"] != p.TargetCluster || a.StartToCloseTimeout.AsDuration() != 10*time.Second || a.RetryPolicy.MaximumAttempts != 1 {
					t.Fatalf("wrong lifecycle %s %v", raw, a)
				}
			}
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			attempt := int32(1)
			if completed == 1 && p.TargetCluster == "retry" {
				attempt = 2
				if a.GetLastFailure().GetApplicationFailureInfo().GetType() != "RetryOnce" {
					t.Fatalf("missing retry failure %v", a)
				}
			}
			if completed == 1 && p.CatchupCluster == "lag-disabled" {
				attempt = 2
				f := a.GetLastFailure()
				if f.GetApplicationFailureInfo().GetType() != "Unavailable" || f.GetApplicationFailureInfo().GetNonRetryable() || f.GetMessage() != disabledMessage {
					t.Fatalf("wrong disabled retry %v", a)
				}
			}
			if scheduled == 0 || started != 0 || a.ScheduledEventId != scheduled || a.Identity != owner || a.Attempt != attempt {
				t.Fatalf("wrong start %v", a)
			}
			started = e.EventId
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			if scheduled == 0 || started == 0 || a.ScheduledEventId != scheduled || a.StartedEventId != started || a.Identity != owner {
				t.Fatalf("wrong completion %v", a)
			}
			completed++
			scheduled = 0
			started = 0
		}
		if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
			f := a.Failure
			if p.CatchupCluster != "lag-missing" || completed != 1 || scheduled == 0 || started == 0 || a.ScheduledEventId != scheduled || a.StartedEventId != started || a.Identity != owner || f.GetMessage() != missingMessage || !f.GetApplicationFailureInfo().GetNonRetryable() || f.GetApplicationFailureInfo().GetType() != "" {
				t.Fatalf("unexpected failure %v", a)
			}
			completed++
			scheduled = 0
			started = 0
		}
		if e.GetWorkflowExecutionFailedEventAttributes() != nil {
			if p.CatchupCluster != "lag-missing" {
				t.Fatal("unexpected workflow failure")
			}
			closed++
		}
		if e.GetWorkflowExecutionCompletedEventAttributes() != nil {
			if p.CatchupCluster == "lag-missing" {
				t.Fatal("missing progress succeeded")
			}
			closed++
		}
		if e.GetWorkflowTaskFailedEventAttributes() != nil || e.GetWorkflowTaskTimedOutEventAttributes() != nil {
			t.Fatalf("workflow task failure %v", e)
		}
	}
	if completed != 3 || wft != 4 || closed != 1 {
		t.Fatalf("activities=%d workflows=%d closed=%d", completed, wft, closed)
	}
}
