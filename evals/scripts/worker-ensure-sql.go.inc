package reclaimresources

import (
	"context"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/serialization"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/searchattribute"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type observedSQL struct {
	manager.VisibilityManager
	calls [][]any
}

func (r *observedSQL) CountWorkflowExecutions(ctx context.Context, req *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
	caller := headers.GetCallerInfo(ctx)
	result, err := r.VisibilityManager.CountWorkflowExecutions(ctx, req)
	if err != nil {
		return nil, err
	}
	r.calls = append(r.calls, []any{req.NamespaceID, req.Namespace, req.Query, caller.CallerName, caller.CallerType, result.Count})
	return result, nil
}
func ensureManager(t *testing.T) manager.VisibilityManager {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	logger := log.NewNoopLogger()
	cfg := &config.SQL{PluginName: "postgres12", ConnectProtocol: "tcp", ConnectAddr: "127.0.0.1:5432", DatabaseName: "reclaim_visibility_eval", User: "reclaim_reader", Password: "reader", MaxConns: 3}
	m, err := visibility.NewManager(&visibility.ManagerParams{
		PersistenceCfg:      &config.Persistence{VisibilityStore: "vis", DataStores: map[string]config.DataStore{"vis": {SQL: cfg}}},
		PersistenceResolver: resolver.NewNoopResolver(), SearchAttributesProvider: searchattribute.NewSystemProvider(),
		SearchAttributesMapperProvider: searchattribute.NewTestMapperProvider(nil),
		MetricsHandler:                 metrics.NoopMetricsHandler, Logger: logger, Serializer: serialization.NewSerializer(),
	}, &visibility.ManagerConfig{MaxReadQPS: func() int { return 1000 }, MaxWriteQPS: func() int { return 1000 }, OperatorRPSRatio: func() float64 { return 0.2 }, SlowQueryThreshold: func() time.Duration { return time.Second }})
	require.NoError(t, err)
	t.Cleanup(m.Close)
	return m
}

func TestEnsureSQL(t *testing.T) {
	m := ensureManager(t)
	data, err := os.ReadFile(os.Getenv("ENSURE_CASES"))
	require.NoError(t, err)
	var cases [][]any
	require.NoError(t, json.Unmarshal(data, &cases))
	require.Len(t, cases, 9)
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
		r := &observedSQL{VisibilityManager: m}
		ns, id := namespace.Name("evals-reclaim-full"), namespace.ID("11111111-1111-4111-8111-111111111111")
		if c[0].(float64) == 0 {
			ns, id = "evals-reclaim-empty", "22222222-2222-4222-8222-222222222222"
		}
		env.RegisterActivity(NewActivities(r, log.NewNoopLogger()))
		_, err := env.ExecuteActivity(name, id, ns, int(c[1].(float64)))
		require.Len(t, r.calls, 1)
		require.Equal(t, int64(c[0].(float64)), r.calls[0][5])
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
