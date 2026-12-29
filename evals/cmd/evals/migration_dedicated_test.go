//go:build migrationpoll

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/proto"
)

const routeProbe = "migration-routing-probe"

type routeInput struct {
	Queue, Activity, Mode, Namespace string
}

func routingWorkflow(ctx workflow.Context, in routeInput) (migration.MetadataResponse, error) {
	if in.Activity == shardedWait {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: in.Queue, StartToCloseTimeout: time.Minute, HeartbeatTimeout: 5 * time.Second, WaitForCancellation: true, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 2, InitialInterval: time.Second}})
		p := migration.CatchUpParams{Namespace: in.Namespace, TargetCluster: "lag-source", CatchupCluster: in.Mode}
		return migration.MetadataResponse{}, workflow.ExecuteActivity(ctx, shardedWait, p).Get(ctx, nil)
	}
	attempts := int32(1)
	if in.Mode == "retry" {
		attempts = 2
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: in.Queue, StartToCloseTimeout: 10 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: attempts, InitialInterval: time.Second, MaximumInterval: time.Second, BackoffCoefficient: 1}})
	if in.Activity == targetMethod {
		var target migration.DescribeTargetClusterResponse
		err := workflow.ExecuteActivity(ctx, in.Activity, migration.DescribeTargetClusterRequest{TargetClusterName: in.Namespace}).Get(ctx, &target)
		return migration.MetadataResponse{ShardCount: target.ShardCount}, err
	}
	var out migration.MetadataResponse
	err := workflow.ExecuteActivity(ctx, in.Activity, migration.MetadataRequest{Namespace: in.Namespace}).Get(ctx, &out)
	return out, err
}

type routeMock struct {
	queue    string
	shards   int32
	registry namespace.Registry
}

func (m *routeMock) GetMetadata(ctx context.Context, in migration.MetadataRequest) (migration.MetadataResponse, error) {
	info := activity.GetInfo(ctx)
	if info.TaskQueue != m.queue {
		return migration.MetadataResponse{}, temporal.NewNonRetryableApplicationError("wrong queue", "Fixture", nil)
	}
	if !strings.HasPrefix(in.Namespace, "mock-") {
		result, err := migration.EvalMetadata(ctx, m.registry, 4, m.queue == primitives.MigrationShardedActivityTQ, in)
		if err != nil {
			return migration.MetadataResponse{}, err
		}
		return *result, nil
	}
	if in.Namespace == "mock-retry" && info.Attempt == 1 {
		return migration.MetadataResponse{}, temporal.NewApplicationError("retry once", "RetryOnce")
	}
	return migration.MetadataResponse{NamespaceID: m.queue, ShardCount: m.shards}, nil
}

func checkDedicatedRoutes(t *testing.T, ctx context.Context, cli client.Client, kind, owner, dir, target, targetID string, statusClient hs.HistoryServiceClient, stop *func()) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	classic, sharded, prefix := migration.EvalMigrationRoutes()
	if classic != primitives.MigrationActivityTQ || sharded != primitives.MigrationShardedActivityTQ || prefix != "Sharded" {
		t.Fatal("unexpected pinned routes")
	}
	driver := worker.New(cli, routeProbe, worker.Options{Identity: "probe-driver", LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflowWithOptions(routingWorkflow, workflow.RegisterOptions{Name: routeProbe})
	must(driver.Start())
	t.Cleanup(driver.Stop)
	routes := []struct {
		queue, prefix string
		shards        int32
	}{{classic, "", 4}, {sharded, prefix, 32}}
	if kind == cluster.Go {
		for _, r := range routes {
			w := worker.New(cli, r.queue, worker.Options{Identity: owner, DisableWorkflowWorker: true})
			w.RegisterActivityWithOptions(&routeMock{r.queue, r.shards, metadataRegistry(cli)}, activity.RegisterOptions{Name: r.prefix})
			if r.queue == sharded {
				registerShardedWait(w, cli, statusClient)
				*stop = sync.OnceFunc(w.Stop)
				cache := startTargetCache(t)
				w.RegisterActivityWithOptions(func(ctx context.Context, in migration.DescribeTargetClusterRequest) (*migration.DescribeTargetClusterResponse, error) {
					return migration.EvalDescribeTarget(ctx, cache, in)
				}, activity.RegisterOptions{Name: targetMethod})
			}
			must(w.Start())
			// The caller checks live poller identities after these cases.
			if r.queue == sharded {
				t.Cleanup(*stop)
			} else {
				t.Cleanup(w.Stop)
			}
		}
	}
	checkTargetCluster(t, ctx, cli, kind, owner, dir, sharded)
	for i, r := range routes {
		checkMetadata(t, ctx, cli, kind, owner, dir, target, targetID, r.queue, r.prefix+"GetMetadata")
		for _, mode := range []string{"success", "retry", "cross"} {
			in := routeInput{r.queue, r.prefix + "GetMetadata", mode, "mock-" + mode}
			if mode == "cross" {
				in.Activity = routes[1-i].prefix + "GetMetadata"
			}
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: routeProbe, WorkflowExecutionTimeout: 45 * time.Second}, routeProbe, in)
			must(err)
			var out migration.MetadataResponse
			err = run.Get(ctx, &out)
			if mode == "cross" {
				if err == nil {
					t.Fatalf("cross-queue activity executed: %v", in)
				}
			} else {
				must(err)
				if out.NamespaceID != r.queue || out.ShardCount != r.shards {
					t.Fatalf("wrong provider for %v: %v", in, out)
				}
			}
			it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			h := &history.History{}
			for it.HasNext() {
				e, err := it.Next()
				must(err)
				h.Events = append(h.Events, e)
			}
			raw, err := proto.Marshal(h)
			must(err)
			must(os.WriteFile(filepath.Join(dir, kind+"-"+r.queue+"-"+mode+".pb"), raw, 0600))
			checkRouteHistory(t, h, owner, in)
			t.Logf("verified dedicated owner=%s queue=%s activity=%s mode=%s run=%s", owner, in.Queue, in.Activity, mode, run.GetRunID())
		}
	}
}

func checkRouteHistory(t *testing.T, h *history.History, owner string, in routeInput) {
	t.Helper()
	var scheduled, started int64
	var terminal, closed int
	attempt := int32(1)
	if in.Mode == "retry" {
		attempt = 2
	}
	for _, e := range h.Events {
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			var input migration.MetadataRequest
			if scheduled != 0 || a.TaskQueue.Name != in.Queue || a.ActivityType.Name != in.Activity || a.RetryPolicy.MaximumAttempts != attempt || len(a.Input.Payloads) != 1 || json.Unmarshal(a.Input.Payloads[0].Data, &input) != nil || input.Namespace != "mock-"+in.Mode {
				t.Fatalf("bad routing schedule %v", a)
			}
			scheduled = e.EventId
		}
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			if started != 0 || scheduled == 0 || a.ScheduledEventId != scheduled || a.Identity != owner || a.Attempt != attempt {
				t.Fatalf("bad routing start %v", a)
			}
			if attempt == 2 && a.GetLastFailure().GetApplicationFailureInfo().GetType() != "RetryOnce" {
				t.Fatalf("missing retry cause %v", a)
			}
			started = e.EventId
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			if in.Mode == "cross" || started == 0 || a.StartedEventId != started || a.ScheduledEventId != scheduled || a.Identity != owner {
				t.Fatalf("bad routing completion %v", a)
			}
			terminal++
		}
		if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
			if in.Mode != "cross" || started == 0 || a.StartedEventId != started || a.ScheduledEventId != scheduled || a.Identity != owner || a.Failure.GetApplicationFailureInfo().GetType() != "ActivityNotRegisteredError" || !strings.Contains(a.Failure.Message, in.Activity) {
				t.Fatalf("unexpected rejection %v", a)
			}
			terminal++
		}
		if e.GetWorkflowExecutionCompletedEventAttributes() != nil && in.Mode != "cross" || e.GetWorkflowExecutionFailedEventAttributes() != nil && in.Mode == "cross" {
			closed++
		}
		if e.GetWorkflowTaskFailedEventAttributes() != nil || e.GetWorkflowTaskTimedOutEventAttributes() != nil {
			t.Fatalf("workflow task failure %v", e)
		}
	}
	if terminal != 1 || closed != 1 {
		t.Fatalf("terminal=%d closed=%d", terminal, closed)
	}
}
