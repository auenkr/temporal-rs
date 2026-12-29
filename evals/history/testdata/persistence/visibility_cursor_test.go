package tests

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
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
		// Only timestamp fractions contain dots in these UUID-keyed fixtures.
		// Exercise both open and closed rows, including equal start times.
		token = strings.ReplaceAll(token, ".", ",")
		switch page {
		case 0:
			token = strings.NewReplacer(
				`"CloseTime"`, `"closeTime"`, `"StartTime"`, `"startTime"`,
				`"RunID"`, `"runId"`, `"QueryTime"`, `"queryTime"`,
			).Replace(token)
			token = strings.TrimSuffix(token, "}") + `,"queryTime":"2025-03-01T9:00:00,123456789Z"}`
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
