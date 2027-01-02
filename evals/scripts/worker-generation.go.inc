package migration

import (
	"context"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	ad "go.temporal.io/server/api/adminservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"os"
	"path/filepath"
	"testing"
)

const genNS = "evals-migration-generate"
const genID = "cccccccc-aaaa-4111-8000-000000000001"

type genRegistry struct{ namespace.Registry }

func (genRegistry) GetNamespaceName(id namespace.ID) (namespace.Name, error) {
	if id != genID {
		panic("foreign namespace")
	}
	return genNS, nil
}

type genTrace struct {
	calls [][]any
	mode  string
}
type genAdmin struct {
	ad.AdminServiceClient
	trace *genTrace
}
type genHistory struct {
	hs.HistoryServiceClient
	trace *genTrace
}

func (g *genTrace) record(ctx context.Context, route, ns, w, r string, a uint32, targets []string) error {
	caller := headers.GetCallerInfo(ctx)
	g.calls = append(g.calls, []any{route, ns, w, r, a, targets, caller.CallerName, caller.CallerType, caller.CallOrigin})
	if w == "gone" {
		return serviceerror.NewNotFound("gone")
	}
	if w == "third" && (g.mode == "fail" || g.mode == "generate-retry") {
		g.mode = "failed"
		return serviceerror.NewUnavailable("offline")
	}
	return nil
}
func (h genHistory) GenerateLastHistoryReplicationTasks(ctx context.Context, r *hs.GenerateLastHistoryReplicationTasksRequest, _ ...grpc.CallOption) (*hs.GenerateLastHistoryReplicationTasksResponse, error) {
	return &hs.GenerateLastHistoryReplicationTasksResponse{StateTransitionCount: 3, HistoryLength: 2}, h.trace.record(ctx, "history", r.NamespaceId, r.Execution.WorkflowId, r.Execution.RunId, r.ArchetypeId, r.TargetClusters)
}
func (h genAdmin) GenerateLastHistoryReplicationTasks(ctx context.Context, r *ad.GenerateLastHistoryReplicationTasksRequest, _ ...grpc.CallOption) (*ad.GenerateLastHistoryReplicationTasksResponse, error) {
	return &ad.GenerateLastHistoryReplicationTasksResponse{StateTransitionCount: 3, HistoryLength: 2}, h.trace.record(ctx, "admin", r.Namespace, r.Execution.WorkflowId, r.Execution.RunId, r.ArchetypeId, r.TargetClusters)
}
func TestGenerationRegistry(t *testing.T) {
	var rows [][]any
	for _, route := range []struct {
		queue   string
		sharded bool
	}{{primitives.DefaultWorkerTaskQueue, false}, {primitives.DefaultWorkerTaskQueue, true}, {primitives.MigrationActivityTQ, false}, {primitives.MigrationShardedActivityTQ, true}} {
		for _, via := range []bool{false, true} {
			var last any
			for _, mode := range []string{"fail", "resume", "done", "malformed"} {
				var suite testsuite.WorkflowTestSuite
				env := suite.NewTestActivityEnvironment()
				trace := &genTrace{calls: [][]any{}, mode: mode}
				a := &activities{NamespaceRegistry: genRegistry{}, HistoryClient: genHistory{trace: trace}, adminClient: genAdmin{trace: trace}, Logger: log.NewNoopLogger(), forceReplicationMetricsHandler: metrics.NoopMetricsHandler, generateMigrationTaskViaFrontend: dynamicconfig.GetBoolPropertyFn(via), enableHistoryRateLimiter: dynamicconfig.GetBoolPropertyFn(via)}
				name := "GenerateReplicationTasks"
				if route.sharded {
					env.RegisterActivityWithOptions(&shardedActivities{activities: a}, activity.RegisterOptions{Name: shardedActivityPrefix})
					name = shardedActivityPrefix + name
				} else {
					env.RegisterActivity(a)
				}
				recorder := &heartbeatRecordingInterceptor{T: t}
				env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{recorder}})
				if mode == "malformed" {
					env.SetHeartbeatDetails("bad")
				} else if last != nil {
					env.SetHeartbeatDetails(last)
				}
				var req generateReplicationTasksRequest
				require.NoError(t, json.Unmarshal([]byte(`{"NamespaceID":"`+genID+`","TargetClusters":["evals-replica"],"RPS":100,"Executions":[{"workflow_id":"first","run_id":"r1"},{"business_id":"gone","run_id":"r2"},{"business_id":"third","workflow_id":"ignored","run_id":"r3","archetype_id":42},{"business_id":"last"}]}`), &req))
				_, err := env.ExecuteActivity(name, &req)
				var failure any
				if mode == "fail" {
					var app *temporal.ApplicationError
					require.ErrorAs(t, err, &app)
					failure = []any{app.Type(), app.NonRetryable(), app.Message()}
				} else {
					require.NoError(t, err)
				}
				last = nil
				if beats := recorder.generateReplicationRecordedHeartbeats; len(beats) > 0 {
					last = beats[len(beats)-1]
				}
				rows = append(rows, []any{route.queue, name, via, mode, trace.calls, last, failure})
			}
		}
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "go.json"), data, 0600))
}
