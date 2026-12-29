package reclaimresources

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
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/primitives"
	"os"
	"path/filepath"
	"testing"
)

type attemptProbe struct {
	interceptor.WorkerInterceptorBase
	interceptor.ActivityInboundInterceptorBase
	interceptor.ActivityOutboundInterceptorBase
	attempt int32
	beats   []any
}

func (p *attemptProbe) InterceptActivity(_ context.Context, next interceptor.ActivityInboundInterceptor) interceptor.ActivityInboundInterceptor {
	p.ActivityInboundInterceptorBase.Next = next
	return p
}
func (p *attemptProbe) Init(next interceptor.ActivityOutboundInterceptor) error {
	p.ActivityOutboundInterceptorBase.Next = next
	return p.ActivityInboundInterceptorBase.Init(p)
}
func (p *attemptProbe) GetInfo(ctx context.Context) activity.Info {
	info := p.ActivityOutboundInterceptorBase.Next.GetInfo(ctx)
	info.Attempt = p.attempt
	return info
}
func (p *attemptProbe) RecordHeartbeat(_ context.Context, details ...any) {
	p.beats = append(p.beats, details...)
}

type ensureReads struct {
	manager.VisibilityManager
	count   int64
	offline bool
	calls   [][]string
}

func (r *ensureReads) CountWorkflowExecutions(ctx context.Context, req *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
	caller := headers.GetCallerInfo(ctx)
	r.calls = append(r.calls, []string{string(req.NamespaceID), string(req.Namespace), req.Query, caller.CallerName, caller.CallerType})
	if r.offline {
		return nil, serviceerror.NewUnavailable("offline")
	}
	return &manager.CountWorkflowExecutionsResponse{Count: r.count}, nil
}
func TestEnsureRegistry(t *testing.T) {
	data, err := os.ReadFile(os.Getenv("ENSURE_CASES"))
	require.NoError(t, err)
	var cases [][]any
	require.NoError(t, json.Unmarshal(data, &cases))
	require.Len(t, cases, 10)
	var rows [][]any
	const name = "EnsureNoExecutionsAdvVisibilityActivity"
	for _, c := range cases {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()
		p := &attemptProbe{attempt: int32(c[2].(float64)), beats: []any{}}
		env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{p}, BackgroundActivityContext: headers.SetCallerType(context.Background(), headers.CallerTypePreemptable)})
		if c[3] != nil {
			env.SetHeartbeatDetails(int(c[3].(float64)))
		}
		r := &ensureReads{count: int64(c[0].(float64)), offline: c[4].(bool)}
		env.RegisterActivity(NewActivities(r, log.NewNoopLogger()))
		_, err := env.ExecuteActivity(name, namespace.ID("fixture-id"), namespace.Name("evals-reclaim-test"), int(c[1].(float64)))
		require.Len(t, r.calls, 1)
		var outcome []any
		if err != nil {
			var app *temporal.ApplicationError
			require.ErrorAs(t, err, &app)
			var detail *int
			if app.HasDetails() {
				detail = new(int)
				require.NoError(t, app.Details(detail))
			}
			outcome = []any{app.Type(), app.NonRetryable(), app.Message(), detail}
		}
		rows = append(rows, []any{primitives.DeleteNamespaceActivityTQ, name, r.calls, p.beats, outcome})
	}
	data, err = json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "go.json"), data, 0600))
}
