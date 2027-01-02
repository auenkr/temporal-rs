package migration

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	ad "go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (genRegistry) GetNamespace(name namespace.Name) (*namespace.Namespace, error) {
	if name != genNS {
		panic("foreign namespace")
	}
	return namespace.NewLocalNamespaceForTest(&p.NamespaceInfo{Id: genID, Name: genNS}, &p.NamespaceConfig{Retention: durationpb.New(time.Hour)}, "active"), nil
}

type genReplica struct {
	ad.AdminServiceClient
	trace *genTrace
	mode  string
	seen  bool
}
type genBean struct {
	client.Bean
	replica *genReplica
}

func (b genBean) GetRemoteAdminClient(target string) (ad.AdminServiceClient, error) {
	if target != "evals-replica" {
		panic("foreign target")
	}
	return b.replica, nil
}
func redirection(ctx context.Context) string {
	md, _ := metadata.FromOutgoingContext(ctx)
	return md.Get("xdc-redirection")[0]
}
func (r *genReplica) DescribeMutableState(ctx context.Context, req *ad.DescribeMutableStateRequest, _ ...grpc.CallOption) (*ad.DescribeMutableStateResponse, error) {
	w := req.Execution.WorkflowId
	r.trace.calls = append(r.trace.calls, []any{"replica", req.Namespace, w, req.Execution.RunId, req.ArchetypeId, req.SkipForceReload, redirection(ctx)})
	if w == "gone" {
		return nil, serviceerror.NewNotFound("gone")
	}
	if w == "third" && (!r.seen || r.mode == "exhausted") {
		r.seen = true
		switch r.mode {
		case "busy":
			return nil, &serviceerror.ResourceExhausted{Cause: enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW}
		case "lag", "expired", "zombie":
			return nil, serviceerror.NewNotFound("pending")
		case "retry", "exhausted":
			return nil, serviceerror.NewUnavailable("offline")
		case "namespace":
			return nil, serviceerror.NewNamespaceNotFound(genNS)
		}
	}
	return &ad.DescribeMutableStateResponse{}, nil
}

type genSource struct {
	genHistory
	mode string
}

func (h genSource) DescribeMutableState(ctx context.Context, req *hs.DescribeMutableStateRequest, _ ...grpc.CallOption) (*hs.DescribeMutableStateResponse, error) {
	w := req.Execution.WorkflowId
	h.trace.calls = append(h.trace.calls, []any{"source", req.NamespaceId, w, req.Execution.RunId, req.ArchetypeId, req.SkipForceReload, redirection(ctx)})
	if w == "gone" {
		return nil, serviceerror.NewNotFound("gone")
	}
	state := &p.WorkflowMutableState{}
	if h.mode == "zombie" {
		state.ExecutionState = &p.WorkflowExecutionState{State: enums.WORKFLOW_EXECUTION_STATE_ZOMBIE}
	}
	if h.mode == "expired" {
		state.ExecutionInfo = &p.WorkflowExecutionInfo{CloseTime: timestamppb.New(time.Unix(1, 0))}
	}
	return &hs.DescribeMutableStateResponse{DatabaseMutableState: state}, nil
}
func TestGenerationLocal(t *testing.T) {
	var rows [][]any
	for _, via := range []bool{false, true} {
		for _, mode := range []string{"success", "generate-retry", "busy", "lag", "expired", "zombie", "retry", "exhausted", "namespace"} {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			trace := &genTrace{mode: mode}
			remote := &genReplica{trace: trace, mode: mode}
			a := &activities{NamespaceRegistry: genRegistry{}, HistoryClient: genSource{genHistory: genHistory{trace: trace}, mode: mode}, adminClient: genAdmin{trace: trace}, clientBean: genBean{replica: remote}, Logger: log.NewNoopLogger(), forceReplicationMetricsHandler: metrics.NoopMetricsHandler, generateMigrationTaskViaFrontend: dynamicconfig.GetBoolPropertyFn(via), enableHistoryRateLimiter: dynamicconfig.GetBoolPropertyFn(false), workflowVerifier: workflowVerifierProvider()}
			env.RegisterActivity(a)
			var req generateReplicationTasksRequest
			require.NoError(t, json.Unmarshal([]byte(`{"NamespaceID":"`+genID+`","TargetClusters":["evals-replica"],"RPS":100,"Executions":[{"workflow_id":"first","run_id":"r1"},{"business_id":"gone","run_id":"r2"},{"business_id":"third","workflow_id":"ignored","run_id":"r3","archetype_id":42},{"business_id":"last"}]}`), &req))
			env.ExecuteWorkflow(func(ctx workflow.Context) (verifyReplicationTasksResponse, error) {
				ctx = workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{StartToCloseTimeout: time.Hour, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 2, InitialInterval: time.Millisecond}})
				var out verifyReplicationTasksResponse
				if err := workflow.ExecuteLocalActivity(ctx, a.GenerateReplicationTasks, &req).Get(ctx, nil); err != nil {
					return out, err
				}
				err := workflow.ExecuteLocalActivity(ctx, a.VerifyReplicationTasks, &verifyReplicationTasksRequest{Namespace: genNS, NamespaceID: genID, TargetClusterName: "evals-replica", Executions: req.Executions, VerifyInterval: time.Millisecond}).Get(ctx, &out)
				return out, err
			})
			var result any
			if mode == "namespace" || mode == "exhausted" {
				var app *temporal.ApplicationError
				require.ErrorAs(t, env.GetWorkflowError(), &app)
				result = []any{app.Type(), app.NonRetryable(), app.Message()}
			} else {
				require.NoError(t, env.GetWorkflowError())
				var out verifyReplicationTasksResponse
				require.NoError(t, env.GetWorkflowResult(&out))
				require.EqualValues(t, 4, out.VerifiedWorkflowCount)
				result = out
			}
			rows = append(rows, []any{via, mode, trace.calls, result})
		}
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "go-local.json"), data, 0600))
}
