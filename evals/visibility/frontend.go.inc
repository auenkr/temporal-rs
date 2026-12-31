package frontend

import (
	"context"
	"github.com/stretchr/testify/require"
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
	"testing"
	"time"
)

func TestVisibilityFrontendParity(t *testing.T) {
	const ns = "test-namespace"
	reg := namespace.NewMockRegistry(gomock.NewController(t))
	reg.EXPECT().GetNamespaceID(namespace.Name(ns)).Return(namespace.ID("bfd5c907-f899-4baf-a7b2-2ab85e623ebd"), nil).AnyTimes()
	base, err := url.Parse("http://127.0.0.1:19200")
	require.NoError(t, err)
	cfg := &esconfig.Config{URL: *base, Version: "v8", Indices: map[string]string{esconfig.VisibilityAppName: "temporal_visibility_v1_eval_list"}}
	mapper := searchattribute.NewTestMapperProvider(&searchattribute.TestMapper{})
	logger := log.NewNoopLogger()
	es, err := elasticsearch.NewVisibilityStore(cfg, nil, searchattribute.NewTestEsProvider(), mapper, reg, nil, dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), dynamicconfig.GetBoolPropertyFnFilteredByNamespace(true), metrics.NoopMetricsHandler, logger)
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
