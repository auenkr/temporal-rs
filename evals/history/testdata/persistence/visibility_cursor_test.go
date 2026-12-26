package tests

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/searchattribute"
	"google.golang.org/grpc/status"
)

func TestRustVisibilityCamelCursor(t *testing.T) {
	s := newRustVisibilitySuite(selectedDatabase(t), allRust)
	s.SetT(t)
	s.SetupSuite()
	defer s.TearDownSuite()
	s.ctx, s.cancel = context.WithTimeout(context.Background(), time.Minute)
	defer s.cancel()

	namespaceID := namespace.ID(uuid.NewString())
	for _, token := range []string{
		`{`, `{"RunID":`, `[`, ` `, `!`, `{bad}`, `{"RunID":!}`, `{}x`, `[]`, `"cursor"`, `123`, `true`,
		`{"RunID":10}`, `{"runId":false}`, `{"RunID":[]}`, `{"RunID":{}}`,
		`{"CloseTime":123}`, `{"StartTime":true}`, `{"QueryTime":[]}`, `{"QueryTime":{}}`,
		`{"StartTime":"bad"}`, `{"CloseTime":""}`, `{"querytime":"2025-02-29T10:00:00Z"}`,
		`{"QueryTime":"2025-13-01T00:00:00Z"}`, `{"StartTime":"2025-01-01T00:00:60Z"}`,
		`{"CloseTime":"2025-01-01 00:00:00Z"}`, `{"StartTime":"2025-01-01T00:00:00"}`,
	} {
		t.Run("malformed/"+token, func(t *testing.T) {
			request := &manager.ListWorkflowExecutionsRequestV2{
				NamespaceID: namespaceID, PageSize: 1, NextPageToken: []byte(token),
			}
			_, want := s.goManager.ListWorkflowExecutions(s.ctx, request)
			_, got := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, request)
			require.Error(t, want)
			require.Error(t, got)
			require.Equal(t, status.Code(want), status.Code(got))
			require.EqualError(t, got, "Other: "+want.Error())
		})
	}
	start := time.Date(2025, 3, 1, 12, 0, 0, 123456000, time.UTC)
	t.Run("namespace-aliases", func(t *testing.T) { s.compareNamespaceAliases(t, start) })
	s.writeRecords(t, s.goManager, namespaceID, "first", start)
	s.writeRecords(t, s.VisibilityMgr.(manager.AdminVisibilityManager), namespaceID, "second", start)
	for _, test := range []struct {
		query string
		rows  int
	}{
		{"", 10},
		{"KeywordList01 = 'ünï' and Bool01 = true", 4},
		{"Keyword01 is null or Int01 in (1000000007, 3000000021)", 6},
		{"Datetime01 > '2025-03-01T12:02:00Z' and Keyword01 starts_with 'key'", 6},
	} {
		t.Run(test.query, func(t *testing.T) {
			count := &manager.CountWorkflowExecutionsRequest{NamespaceID: namespaceID, Query: test.query}
			want, err := s.goManager.CountWorkflowExecutions(s.ctx, count)
			require.NoError(t, err)
			require.EqualValues(t, test.rows, want.Count)
			got, err := s.VisibilityMgr.CountWorkflowExecutions(s.ctx, count)
			require.NoError(t, err)
			require.Equal(t, want.Count, got.Count)
			s.compareCursorPages(t, namespaceID, test.query, test.rows)
		})
	}
}

func (s *rustVisibilitySuite) compareNamespaceAliases(t *testing.T, start time.Time) {
	cfg := s.DefaultTestCluster.Config()
	provider := searchattribute.NewMapperProvider(nil, s.NamespaceRegistry, s.SearchAttributesProvider, "")
	control, err := visibility.NewManager(&visibility.ManagerParams{
		PersistenceCfg:                 &cfg,
		PersistenceResolver:            resolver.NewNoopResolver(),
		SearchAttributesProvider:       s.SearchAttributesProvider,
		SearchAttributesMapperProvider: provider,
		NamespaceRegistry:              s.NamespaceRegistry,
		ChasmRegistry:                  chasm.NewRegistry(nil),
		MetricsHandler:                 metrics.NoopMetricsHandler,
		Logger:                         s.Logger,
		Serializer:                     serialization.NewSerializer(),
	}, &visibility.ManagerConfig{
		MaxReadQPS:         dynamicconfig.GetIntPropertyFn(1000),
		MaxWriteQPS:        dynamicconfig.GetIntPropertyFn(1000),
		OperatorRPSRatio:   dynamicconfig.GetFloatPropertyFn(0.2),
		SlowQueryThreshold: dynamicconfig.GetDurationPropertyFn(time.Second),
	})
	require.NoError(t, err)
	defer control.Close()
	for _, test := range []struct {
		name  namespace.Name
		alias string
		other string
	}{
		{"visibility-east", "EastCustomer", "WestCustomer"},
		{"visibility-west", "WestCustomer", "EastCustomer"},
	} {
		id := namespace.ID(uuid.NewString())
		entry := namespace.NewLocalNamespaceForTest(nil, &persistencespb.NamespaceConfig{
			CustomSearchAttributeAliases: map[string]string{"Keyword01": test.alias},
		}, "test")
		s.NamespaceRegistry.EXPECT().GetCustomSearchAttributesMapper(test.name).Return(entry.CustomSearchAttributesMapper(), nil).AnyTimes()
		s.writeRecords(t, s.goManager, id, "go", start)
		s.writeRecords(t, s.VisibilityMgr.(manager.AdminVisibilityManager), id, "rust", start)
		count := &manager.CountWorkflowExecutionsRequest{NamespaceID: id, Namespace: test.name}
		count.Query = test.other + " starts_with 'key'"
		_, wantErr := control.CountWorkflowExecutions(s.ctx, count)
		_, gotErr := s.VisibilityMgr.CountWorkflowExecutions(s.ctx, count)
		require.Error(t, wantErr)
		requireSameError(t, wantErr, gotErr)
		count.Query = test.alias + " starts_with 'key'"
		wantCount, err := control.CountWorkflowExecutions(s.ctx, count)
		require.NoError(t, err)
		require.EqualValues(t, 8, wantCount.Count)
		gotCount, err := s.VisibilityMgr.CountWorkflowExecutions(s.ctx, count)
		require.NoError(t, err)
		require.Equal(t, wantCount.Count, gotCount.Count)
		list := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: id, Namespace: test.name, Query: count.Query, PageSize: 3}
		for page, size := range []int{3, 3, 2} {
			want, err := control.ListWorkflowExecutions(s.ctx, list)
			require.NoError(t, err)
			got, err := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, list)
			require.NoError(t, err)
			require.Len(t, want.Executions, size)
			require.Len(t, got.Executions, size)
			for index, execution := range want.Executions {
				fields := execution.GetSearchAttributes().GetIndexedFields()
				require.Contains(t, fields, test.alias)
				require.NotContains(t, fields, "Keyword01")
				require.NotContains(t, fields, "Int01")
				requireSameMessage(t, execution, got.Executions[index])
			}
			requireSamePageToken(t, page == 0, want.NextPageToken, got.NextPageToken)
			list.NextPageToken = got.NextPageToken
		}
		require.Empty(t, list.NextPageToken)
	}
}

func (s *rustVisibilitySuite) compareCursorPages(t *testing.T, namespaceID namespace.ID, query string, rows int) {
	request := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: namespaceID, PageSize: 1, Query: query}
	seen := make(map[string]bool)
	for page := 0; page <= rows; page++ {
		want, err := s.goManager.ListWorkflowExecutions(s.ctx, request)
		require.NoError(t, err)
		got, err := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, request)
		require.NoError(t, err)
		requireSamePageToken(t, page == 0 || page == 3, want.NextPageToken, got.NextPageToken)
		if page == rows {
			require.Empty(t, want.Executions)
			require.Empty(t, got.Executions)
			require.Empty(t, want.NextPageToken)
			break
		}
		require.Len(t, want.Executions, 1)
		require.Len(t, got.Executions, 1)
		requireSameMessage(t, want.Executions[0], got.Executions[0])
		runID := want.Executions[0].GetExecution().GetRunId()
		require.False(t, seen[runID])
		seen[runID] = true
		require.NotEmpty(t, want.NextPageToken)
		token := string(want.NextPageToken)
		switch page {
		case 0:
			token = strings.NewReplacer(
				`"CloseTime"`, `"closeTime"`, `"StartTime"`, `"startTime"`,
				`"RunID"`, `"runId"`, `"QueryTime"`, `"queryTime"`,
			).Replace(token)
		case 1:
			token = strings.NewReplacer(
				`"CloseTime"`, `"cLoſEtImE"`, `"StartTime"`, `"STARTTIME"`,
				`"RunID"`, `"RuNiD"`, `"QueryTime"`, `"qUeRyTiMe"`,
			).Replace(token)
		case 2:
			token = strings.TrimSuffix(token, "}") + `,"QUERYTIME":null}`
		default:
			token = `{"RunID":"wrong","runID":"also wrong","CloseTime":"2000-01-01T00:00:00Z",` +
				`"starttime":"2000-01-01T00:00:00Z","QueryTime":"2000-01-01T00:00:00Z",` +
				strings.Trim(token, "{}") + `,"runid":null,"StartTime":null,"CloseTime":null,"other":[{}]}`
		}
		request.NextPageToken = []byte(token)
	}
}
