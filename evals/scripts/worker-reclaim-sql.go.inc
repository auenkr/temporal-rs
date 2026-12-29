package deleteexecutions_test

import (
	"context"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/serialization"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/searchattribute"
	"go.temporal.io/server/service/worker/deletenamespace/deleteexecutions"
	"go.temporal.io/server/service/worker/deletenamespace/reclaimresources"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type sqlReads struct {
	manager.VisibilityManager
	ids   []string
	calls int
}

func (r *sqlReads) ListWorkflowExecutions(ctx context.Context, req *manager.ListWorkflowExecutionsRequestV2) (*manager.ListWorkflowExecutionsResponse, error) {
	resp, err := r.VisibilityManager.ListWorkflowExecutions(ctx, req)
	if err != nil {
		return nil, err
	}
	r.calls++
	r.ids = []string{}
	for _, e := range resp.Executions {
		r.ids = append(r.ids, e.GetExecution().GetRunId())
	}
	return resp, nil
}

type page struct {
	Input  string
	IDs    []string
	Output string
}
type scan struct {
	Namespace string
	ID        string
	Size      int
	Count     int64
	Pages     []page
}

func TestReclaimSQL(t *testing.T) {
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
	defer m.Close()
	reader := &sqlReads{VisibilityManager: m}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(deleteexecutions.NewLocalActivities(reader, metrics.NoopMetricsHandler, logger))
	env.RegisterActivity(reclaimresources.NewLocalActivities(reader, nil, nil, logger))
	dir := os.Getenv("RESULTS")
	var scans []scan
	replay := os.Getenv("REPLAY_RUST") == "1"
	if replay {
		data, err := os.ReadFile(filepath.Join(dir, "rust.json"))
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(data, &scans))
		require.Len(t, scans, 3)
	} else {
		for _, size := range []int{2, 4, 3} {
			s := scan{Namespace: "evals-reclaim-full", ID: "11111111-1111-4111-8111-111111111111", Size: size}
			if size == 3 {
				s.Namespace = "evals-reclaim-empty"
				s.ID = "22222222-2222-4222-8222-222222222222"
			}
			scans = append(scans, s)
		}
	}
	resumed := 0
	for i := range scans {
		s := &scans[i]
		ns, id := namespace.Name(s.Namespace), namespace.ID(s.ID)
		read := func(input string) page {
			before := reader.calls
			result, err := env.ExecuteActivity("GetNextPageTokenActivity", deleteexecutions.GetNextPageTokenParams{Namespace: ns, NamespaceID: id, PageSize: s.Size, NextPageToken: []byte(input)})
			require.NoError(t, err)
			require.Equal(t, before+1, reader.calls)
			var token []byte
			require.NoError(t, result.Get(&token))
			return page{input, reader.ids, string(token)}
		}
		if replay {
			for _, p := range s.Pages[1:] {
				require.NotEmpty(t, p.Input)
				require.Equal(t, p, read(p.Input))
				resumed++
			}
			continue
		}
		result, err := env.ExecuteActivity("CountExecutionsAdvVisibilityActivity", id, ns)
		require.NoError(t, err)
		require.NoError(t, result.Get(&s.Count))
		var input string
		for {
			require.Less(t, len(s.Pages), 5)
			p := read(input)
			s.Pages = append(s.Pages, p)
			if p.Output == "" {
				break
			}
			input = p.Output
		}
	}
	if replay {
		require.Equal(t, 4, resumed)
		return
	}
	data, err := json.Marshal(scans)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.json"), data, 0600))
}
