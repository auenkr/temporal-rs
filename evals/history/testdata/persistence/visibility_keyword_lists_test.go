package tests

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/namespace"
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/searchattribute/sadefs"
)

func TestRustVisibilityKeywordLists(t *testing.T) {
	t.Run("default", func(t *testing.T) { compareKeywordLists(t, selectedDatabase(t)) })
	if os.Getenv("RUST_STORE_DB") == "postgresql" {
		t.Run("pgx", func(t *testing.T) {
			compareKeywordLists(t, rustDatabase{options: func() *persistencetests.TestBaseOptions {
				return persistencetests.GetPostgreSQLTestClusterOption(postgresql.PluginNamePGX, nil)
			}})
		})
	}
}

func compareKeywordLists(t *testing.T, db rustDatabase) {
	s := newRustVisibilitySuite(db, allRust)
	s.SetT(t)
	s.SetupSuite()
	t.Cleanup(s.TearDownSuite)
	s.ctx, s.cancel = context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(s.cancel)
	ns := namespace.ID(uuid.NewString())
	stores := []manager.AdminVisibilityManager{s.goManager, s.VisibilityMgr.(manager.AdminVisibilityManager)}
	start := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	attrs := func(items []string) *commonpb.SearchAttributes {
		if items == nil {
			return nil
		}
		return &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
			"KeywordList01": sadefs.MustEncodeValue(items, enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST),
		}}
	}
	for i, writer := range stores {
		for _, row := range []struct {
			name    string
			items   []string
			replace bool
		}{
			{"missing", nil, false},
			{"empty", []string{}, false},
			{"blank", []string{""}, false},
			{"hit", []string{"red", "blue", "red"}, false},
			{"other", []string{"green"}, false},
			{"removed", nil, true},
			{"cleared", []string{}, true},
		} {
			base := &manager.VisibilityRequestBase{
				NamespaceID: ns, WorkflowTypeName: "lists", TaskQueue: "queue", TaskID: 1,
				StartTime: start, ExecutionTime: start, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				Execution: &commonpb.WorkflowExecution{
					WorkflowId: fmt.Sprintf("%d-%s", i, row.name), RunId: uuid.NewString(),
				},
				SearchAttributes: attrs(row.items),
			}
			if row.replace {
				base.SearchAttributes = attrs([]string{"red", "obsolete"})
			}
			require.NoError(t, writer.RecordWorkflowExecutionStarted(s.ctx,
				&manager.RecordWorkflowExecutionStartedRequest{VisibilityRequestBase: base}))
			if row.replace {
				base.TaskID++
				base.SearchAttributes = attrs(row.items)
				require.NoError(t, stores[1-i].UpsertWorkflowExecution(s.ctx,
					&manager.UpsertWorkflowExecutionRequest{VisibilityRequestBase: base}))
			}
		}
	}

	missing := []string{"missing", "removed"}
	negative := []string{"empty", "blank", "cleared", "other"}
	// SQLite negates the FTS rowid subquery, which includes missing rows
	// in the complement. The JSON stores negate a nullable predicate.
	if os.Getenv("RUST_STORE_DB") == "sqlite" {
		negative = append(negative, missing...)
	}
	for _, tc := range []struct {
		query string
		names []string
	}{
		{"KeywordList01 is null", missing},
		{"KeywordList01 is not null", []string{"empty", "blank", "hit", "other", "cleared"}},
		{"KeywordList01 = 'red'", []string{"hit"}},
		{"KeywordList01 = 'obsolete'", []string{}},
		{"KeywordList01 in ('blue', 'green', 'red')", []string{"hit", "other"}},
		{"KeywordList01 != 'red'", negative},
		{"KeywordList01 not in ('red', 'blue')", negative},
		{"not (KeywordList01 = 'red')", negative},
		{"KeywordList01 is null or KeywordList01 != 'red'", []string{"missing", "removed", "empty", "blank", "cleared", "other"}},
		{"KeywordList01 is not null and KeywordList01 not in ('red', 'green')", []string{"empty", "blank", "cleared"}},
		// An empty FTS phrase and a JSON array member need not behave alike.
		{"KeywordList01 = ''", nil},
		{"KeywordList01 not in ('', 'green')", nil},
	} {
		t.Run(tc.query, func(t *testing.T) {
			req := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: ns, Query: tc.query, PageSize: 20}
			want, err := s.goManager.ListWorkflowExecutions(s.ctx, req)
			require.NoError(t, err)
			got, err := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, req)
			require.NoError(t, err)
			require.Len(t, got.Executions, len(want.Executions))
			var ids []string
			for i, row := range want.Executions {
				requireSameMessage(t, row, got.Executions[i])
				ids = append(ids, row.GetExecution().GetWorkflowId())
			}
			t.Logf("%s matched %v", tc.query, ids)
			if tc.names != nil {
				var expected []string
				for _, name := range tc.names {
					expected = append(expected, "0-"+name, "1-"+name)
				}
				require.ElementsMatch(t, expected, ids)
			}
			for _, reader := range stores {
				count, err := reader.CountWorkflowExecutions(s.ctx, &manager.CountWorkflowExecutionsRequest{
					NamespaceID: ns, Query: tc.query,
				})
				require.NoError(t, err)
				require.EqualValues(t, len(ids), count.Count)
			}
		})
	}
}
