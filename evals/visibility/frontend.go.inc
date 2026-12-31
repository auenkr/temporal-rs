package frontend

import (
	"context"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/esconfig"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/searchattribute"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestVisibilityFrontendParity(t *testing.T) {
	const ns = "test-namespace"
	history := os.Getenv("HISTORY_FRONTEND") != ""
	id := namespace.ID("bfd5c907-f899-4baf-a7b2-2ab85e623ebd")
	index := "temporal_visibility_v1_eval_list"
	provider := searchattribute.NewTestEsProvider()
	if history {
		id = "07f740a0-f6bb-4157-a30f-22063109b9e6"
		index = "temporal_visibility_v1_eval_history_rust"
		provider = searchattribute.NewTestProvider()
	}
	reg := namespace.NewMockRegistry(gomock.NewController(t))
	reg.EXPECT().GetNamespaceID(namespace.Name(ns)).Return(id, nil).AnyTimes()
	base, err := url.Parse("http://127.0.0.1:19200")
	require.NoError(t, err)
	cfg := &esconfig.Config{URL: *base, Version: "v8", Indices: map[string]string{esconfig.VisibilityAppName: index}}
	mapper := searchattribute.NewTestMapperProvider(&searchattribute.TestMapper{})
	logger := log.NewNoopLogger()
	es, err := elasticsearch.NewVisibilityStore(cfg, nil, provider, mapper, reg, nil, dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true), metrics.NoopMetricsHandler, logger)
	require.NoError(t, err)
	m := visibility.NewEvalManager(es, logger, mapper, reg, nil)
	defer m.Close()
	handler := &WorkflowHandler{config: &Config{VisibilityMaxPageSize: dynamicconfig.GetIntPropertyFnFilteredByNamespace(1000)}, logger: logger, namespaceRegistry: reg, visibilityMgr: m}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.UnaryInterceptor(interceptor.NewServiceErrorInterceptor(dynamicconfig.GetIntPropertyFn(4096), metrics.NoopMetricsHandler, logger).Intercept))
	api.RegisterWorkflowServiceServer(srv, handler)
	go srv.Serve(l)
	defer srv.Stop()
	client := func(addr string) api.WorkflowServiceClient {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		return api.NewWorkflowServiceClient(conn)
	}
	g, r := client(l.Addr().String()), client(os.Getenv("RUST_FRONTEND"))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if history {
		verifyHistoryStages(t, ctx, g, r)
		return
	}
	for _, tc := range []struct{ q, ids string }{{"", "cbaedf"}, {"ORDER BY AliasForCustomIntField ASC", "abcdef"}, {"AliasForCustomKeywordField = 'red'", "bdf"}, {"RunId = 'absent'", ""}} {
		req := &api.ListWorkflowExecutionsRequest{Namespace: ns, Query: tc.q, PageSize: 2}
		ids := ""
		for page := 0; ; page++ {
			require.Less(t, page, 8)
			a, err := g.ListWorkflowExecutions(ctx, req)
			require.NoError(t, err)
			b, err := r.ListWorkflowExecutions(ctx, req)
			require.NoError(t, err)
			ga, rb := a.NextPageToken, b.NextPageToken
			a.NextPageToken = nil
			b.NextPageToken = nil
			require.True(t, proto.Equal(a, b), tc.q)
			for _, e := range a.Executions {
				ids += e.Execution.RunId
			}
			require.Equal(t, len(ga) == 0, len(rb) == 0)
			if len(ga) == 0 {
				break
			}
			req.NextPageToken = ga
			if page%2 == 0 {
				req.NextPageToken = rb
			}
		}
		require.Equal(t, tc.ids, ids)
		t.Logf("mixed gRPC list %q matched %q", tc.q, ids)
	}
	for _, q := range []string{"", "RunId = 'absent'", "AliasForCustomKeywordField = 'red'", "GROUP BY ExecutionStatus", "GROUP BY TemporalNamespaceDivision"} {
		req := &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: q}
		a, err := g.CountWorkflowExecutions(ctx, req)
		require.NoError(t, err)
		b, err := r.CountWorkflowExecutions(ctx, req)
		require.NoError(t, err)
		require.True(t, proto.Equal(a, b), q)
		t.Logf("gRPC count %q matched %d", q, a.Count)
	}
	for _, c := range []api.WorkflowServiceClient{g, r} {
		for _, req := range []*api.ListWorkflowExecutionsRequest{{Namespace: ns, Query: "GROUP BY ExecutionStatus"}, {Namespace: ns, NextPageToken: []byte(`{"SearchAfter":[1]}`)}, {Namespace: ns, NextPageToken: []byte("{")}} {
			_, err := c.ListWorkflowExecutions(ctx, req)
			require.Equal(t, codes.InvalidArgument, status.Code(err), err)
		}
		_, err := c.CountWorkflowExecutions(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: "GROUP BY WorkflowId"})
		require.Equal(t, codes.InvalidArgument, status.Code(err), err)
	}
}

// Run the actual History queue fixture once. Each stage waits for both readers.
func verifyHistoryStages(t *testing.T, ctx context.Context, g, r api.WorkflowServiceClient) {
	dir := os.Getenv("NODE_RESULTS")
	cmd := exec.CommandContext(ctx, "cargo", "test", "--locked", "-p", "temporal-history", "--lib", "shard::tests::queues::elasticsearch_history::elasticsearch_history_path", "--", "--exact", "--nocapture")
	cmd.Dir = filepath.Join(dir, "..", "rust")
	cmd.Env = append(os.Environ(), "RUST_MIN_STACK=16777216")
	logFile, err := os.Create(filepath.Join(dir, "history-rust.log"))
	require.NoError(t, err)
	defer logFile.Close()
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var run string
	for _, stage := range []string{"start", "upsert", "close"} {
		path := filepath.Join(dir, stage)
		for {
			data, err := os.ReadFile(path + ".ready")
			if err == nil {
				if stage == "start" {
					run = string(data)
					require.NotEmpty(t, run)
				}
				require.Equal(t, run, string(data))
				break
			}
			require.True(t, os.IsNotExist(err))
			select {
			case err := <-done:
				t.Fatalf("History ended before %s: %v", stage, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(50 * time.Millisecond):
			}
		}
		const filter = "WorkflowId = 'wf'"
		req := &api.ListWorkflowExecutionsRequest{Namespace: "test-namespace", Query: filter, PageSize: 5}
		a, err := g.ListWorkflowExecutions(ctx, req)
		require.NoError(t, err)
		b, err := r.ListWorkflowExecutions(ctx, req)
		require.NoError(t, err)
		require.True(t, proto.Equal(a, b), "%s Go %v Rust %v", stage, a, b)
		require.Len(t, a.Executions, 1)
		e := a.Executions[0]
		require.Equal(t, run, e.Execution.RunId)
		require.Equal(t, "wf", e.Execution.WorkflowId)
		running, blue := int64(1), int64(0)
		if stage == "close" {
			running = 0
			require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, e.Status)
			require.NotNil(t, e.CloseTime)
			require.Positive(t, e.HistoryLength)
		} else {
			require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_RUNNING, e.Status)
			require.Nil(t, e.CloseTime)
		}
		attr := e.GetSearchAttributes().GetIndexedFields()["AliasForKeyword01"]
		if stage != "start" {
			blue = 1
			require.Equal(t, `"blue"`, string(attr.GetData()))
		} else {
			require.Nil(t, attr)
		}
		for q, want := range map[string]int64{filter: 1, filter + " AND ExecutionStatus = 'Running'": running, filter + " AND ExecutionStatus = 'Completed'": 1 - running, filter + " AND AliasForKeyword01 = 'blue'": blue, filter + " GROUP BY ExecutionStatus": 1} {
			c := &api.CountWorkflowExecutionsRequest{Namespace: "test-namespace", Query: q}
			x, err := g.CountWorkflowExecutions(ctx, c)
			require.NoError(t, err)
			y, err := r.CountWorkflowExecutions(ctx, c)
			require.NoError(t, err)
			require.True(t, proto.Equal(x, y), q)
			require.Equal(t, want, x.Count, q)
		}
		t.Logf("History to both Frontends %s run=%s status=%s blue=%d", stage, run, e.Status, blue)
		require.NoError(t, os.WriteFile(path+".verified", nil, 0600))
	}
	require.NoError(t, <-done)
}
