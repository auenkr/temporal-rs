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

func TestRustVisibilityWriteOrder(t *testing.T) {
	t.Run("default", func(t *testing.T) { compareVisibilityWriteOrder(t, selectedDatabase(t)) })
	if os.Getenv("RUST_STORE_DB") == "postgresql" {
		t.Run("pgx", func(t *testing.T) {
			compareVisibilityWriteOrder(t, rustDatabase{options: func() *persistencetests.TestBaseOptions {
				return persistencetests.GetPostgreSQLTestClusterOption(postgresql.PluginNamePGX, nil)
			}})
		})
	}
}

func compareVisibilityWriteOrder(t *testing.T, db rustDatabase) {
	s := newRustVisibilitySuite(db, allRust)
	s.SetT(t)
	s.SetupSuite()
	t.Cleanup(s.TearDownSuite)
	s.ctx, s.cancel = context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(s.cancel)
	stores := []manager.AdminVisibilityManager{s.goManager, s.VisibilityMgr.(manager.AdminVisibilityManager)}
	start := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	type event struct {
		kind, label string
		version     int64
	}
	events := []event{
		{"start", "original", 30},
		{"close", "earlyclose", 10},
		{"upsert", "earlyupdate", 20},
		{"close", "equalindex", 20},
		{"close", "closed", 40},
		{"upsert", "equalupdate", 40},
		{"close", "lateclose", 35},
		{"start", "duplicatestart", 50},
		{"upsert", "newupdate", 41},
		{"close", "final", 42},
	}
	// The Go-only control and both mixed sequences use independent rows.
	for lane, name := range []string{"GoOnly", "GoFirst", "RustFirst"} {
		t.Run(name, func(t *testing.T) {
			ns := namespace.ID(uuid.NewString())
			execution := &commonpb.WorkflowExecution{WorkflowId: "write-order", RunId: uuid.NewString()}
			get := &manager.GetWorkflowExecutionRequest{NamespaceID: ns, WorkflowID: execution.WorkflowId, RunID: execution.RunId}
			var main, index event
			for step, e := range events {
				writer := stores[0]
				if lane != 0 {
					writer = stores[(lane-1+step)%2]
				}
				base := &manager.VisibilityRequestBase{
					NamespaceID: ns, Execution: execution, TaskID: e.version, WorkflowTypeName: e.label,
					TaskQueue: "queue", StartTime: start, ExecutionTime: start,
					Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
					SearchAttributes: &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
						"Keyword01": sadefs.MustEncodeValue(e.label, enumspb.INDEXED_VALUE_TYPE_KEYWORD),
					}},
				}
				switch e.kind {
				case "start":
					require.NoError(t, writer.RecordWorkflowExecutionStarted(s.ctx,
						&manager.RecordWorkflowExecutionStartedRequest{VisibilityRequestBase: base}))
				case "upsert":
					require.NoError(t, writer.UpsertWorkflowExecution(s.ctx,
						&manager.UpsertWorkflowExecutionRequest{VisibilityRequestBase: base}))
				case "close":
					base.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
					require.NoError(t, writer.RecordWorkflowExecutionClosed(s.ctx,
						&manager.RecordWorkflowExecutionClosedRequest{
							VisibilityRequestBase: base, HistoryLength: e.version,
							CloseTime:         start.Add(time.Duration(e.version) * time.Second),
							ExecutionDuration: time.Duration(e.version) * time.Second,
						}))
				}

				previous := index.label
				if step == 0 {
					main, index = e, e
					if os.Getenv("RUST_STORE_DB") == "mysql" {
						index.version = 0
					}
				} else if e.kind != "start" {
					if e.version > main.version {
						main = e
					}
					if e.version > index.version {
						index = e
					}
				}
				want, err := stores[0].GetWorkflowExecution(s.ctx, get)
				require.NoError(t, err)
				require.Equal(t, main.label, want.Execution.GetType().GetName(), e.label)
				require.Equal(t, `"`+main.label+`"`, string(want.Execution.GetSearchAttributes().GetIndexedFields()["Keyword01"].GetData()), e.label)
				if main.kind == "close" {
					require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, want.Execution.GetStatus())
					require.Equal(t, main.version, want.Execution.GetHistoryLength())
					require.True(t, start.Add(time.Duration(main.version)*time.Second).Equal(want.Execution.GetCloseTime().AsTime()))
				} else {
					require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, want.Execution.GetStatus())
					require.Nil(t, want.Execution.GetCloseTime())
				}
				got, err := stores[1].GetWorkflowExecution(s.ctx, get)
				require.NoError(t, err)
				requireSameMessage(t, want.Execution, got.Execution)

				for label := range map[string]bool{previous: true, e.label: true, index.label: true, main.label: true} {
					if label == "" {
						continue
					}
					query := fmt.Sprintf("Keyword01 = '%s'", label)
					n := 0
					if label == index.label {
						n = 1
					}
					for _, reader := range stores {
						page, err := reader.ListWorkflowExecutions(s.ctx, &manager.ListWorkflowExecutionsRequestV2{
							NamespaceID: ns, Query: query, PageSize: 2,
						})
						require.NoError(t, err)
						require.Len(t, page.Executions, n, "after %s: %s", e.label, query)
						if n == 1 {
							requireSameMessage(t, want.Execution, page.Executions[0])
						}
						count, err := reader.CountWorkflowExecutions(s.ctx, &manager.CountWorkflowExecutionsRequest{
							NamespaceID: ns, Query: query,
						})
						require.NoError(t, err)
						require.EqualValues(t, n, count.Count, "after %s: %s", e.label, query)
					}
				}
			}
		})
	}
}
