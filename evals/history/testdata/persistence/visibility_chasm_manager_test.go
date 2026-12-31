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
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/searchattribute/sadefs"
)

type visibilityRecord struct{ chasm.UnimplementedComponent }

func (*visibilityRecord) LifecycleState(chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

type visibilityLibrary struct {
	chasm.UnimplementedLibrary
	record *chasm.RegistrableComponent
}

func (*visibilityLibrary) Name() string { return "visibilitytest" }

func (l *visibilityLibrary) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{l.record}
}

func TestRustMySQLChasmManager(t *testing.T) {
	if os.Getenv("RUST_STORE_DB") != "mysql" {
		t.Skip("MySQL stores the CHASM index separately")
	}
	s := newRustVisibilitySuite(selectedDatabase(t), allRust)
	s.SetT(t)
	s.SetupSuite()
	t.Cleanup(s.TearDownSuite)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)

	// The standard workflow suite has an empty registry. Open the pinned Go
	// manager with the same test component as the Rust interop registry.
	registry := chasm.NewRegistry(s.Logger)
	record := chasm.NewRegistrableComponent[*visibilityRecord]("record",
		chasm.WithSearchAttributes(chasm.NewSearchAttributeKeyword("RecordLabel", chasm.SearchAttributeFieldKeyword01)))
	require.NoError(t, registry.Register(&visibilityLibrary{record: record}))
	cfg := s.DefaultTestCluster.Config()
	goManager, err := visibility.NewManager(&visibility.ManagerParams{
		PersistenceCfg: &cfg, PersistenceResolver: resolver.NewNoopResolver(),
		SearchAttributesProvider: s.SearchAttributesProvider, SearchAttributesMapperProvider: s.SearchAttributesMapperProvider,
		NamespaceRegistry: s.NamespaceRegistry, ChasmRegistry: registry,
		MetricsHandler: metrics.NoopMetricsHandler, Logger: s.Logger, Serializer: serialization.NewSerializer(),
	}, &visibility.ManagerConfig{
		MaxReadQPS:         dynamicconfig.GetIntPropertyFn(1000),
		MaxWriteQPS:        dynamicconfig.GetIntPropertyFn(1000),
		OperatorRPSRatio:   dynamicconfig.GetFloatPropertyFn(0.2),
		SlowQueryThreshold: dynamicconfig.GetDurationPropertyFn(time.Second),
	})
	require.NoError(t, err)
	t.Cleanup(goManager.Close)
	stores := []manager.VisibilityManager{goManager, s.VisibilityMgr}
	start := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	keyword := func(v string) *commonpb.Payload {
		return sadefs.MustEncodeValue(v, enumspb.INDEXED_VALUE_TYPE_KEYWORD)
	}
	for lane, name := range []string{"GoOnly", "GoFirst", "RustFirst"} {
		t.Run(name, func(t *testing.T) {
			ns := namespace.ID(uuid.NewString())
			run := uuid.NewString()
			base := &manager.VisibilityRequestBase{
				NamespaceID: ns, Namespace: namespace.Name("namespace-" + ns.String()),
				Execution:        &commonpb.WorkflowExecution{WorkflowId: name, RunId: run},
				WorkflowTypeName: "record", TaskQueue: "queue", StartTime: start, ExecutionTime: start,
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			}
			// Same CHASM field, different division. Its label must never
			// contribute to the requested archetype's results.
			decoy := *base
			decoy.Execution = &commonpb.WorkflowExecution{WorkflowId: "decoy", RunId: uuid.NewString()}
			decoy.TaskID = 1
			decoy.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
				"TemporalKeyword01": keyword("stale"),
			}}
			require.NoError(t, goManager.RecordWorkflowExecutionStarted(ctx,
				&manager.RecordWorkflowExecutionStartedRequest{VisibilityRequestBase: &decoy}))

			for step, e := range []struct {
				task                    int64
				label, match, projected string
			}{
				{30, "start", "start", "start"},
				{10, "stale", "stale", "start"},
				{10, "equal", "stale", "start"},
				{40, "fresh", "fresh", "fresh"},
				{35, "late", "fresh", "fresh"},
			} {
				writer := goManager
				if lane != 0 {
					writer = stores[(step+lane-1)%2]
				}
				base.TaskID = e.task
				base.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
					sadefs.TemporalNamespaceDivision: keyword(fmt.Sprint(record.ID())),
					"TemporalKeyword01":              keyword(e.label),
					"Keyword01":                      keyword("unrelated"),
				}}
				if step == 0 {
					require.NoError(t, writer.RecordWorkflowExecutionStarted(ctx,
						&manager.RecordWorkflowExecutionStartedRequest{VisibilityRequestBase: base}))
				} else {
					require.NoError(t, writer.UpsertWorkflowExecution(ctx,
						&manager.UpsertWorkflowExecutionRequest{VisibilityRequestBase: base}))
				}
				for _, candidate := range []string{"start", "stale", "equal", "fresh", "late"} {
					query := fmt.Sprintf("RecordLabel = '%s'", candidate)
					list := &visibilityservice.ListChasmExecutionsRequest{
						ArchetypeId: record.ID(), NamespaceId: ns.String(), Namespace: base.Namespace.String(), Query: query, PageSize: 5,
					}
					count := &visibilityservice.CountChasmExecutionsRequest{
						ArchetypeId: record.ID(), NamespaceId: ns.String(), Namespace: base.Namespace.String(), Query: query,
					}
					want, err := goManager.ListChasmExecutions(ctx, list)
					require.NoError(t, err, e.label)
					got, err := s.VisibilityMgr.ListChasmExecutions(ctx, list)
					require.NoError(t, err, e.label)
					requireSameMessage(t, want, got)
					n := 0
					if candidate == e.match {
						n = 1
						require.Len(t, got.Executions, 1)
						row := got.Executions[0]
						require.Equal(t, run, row.RunId)
						requireSameMessage(t, keyword(e.projected), row.GetChasmSearchAttributes().GetIndexedFields()["RecordLabel"])
					}
					require.Len(t, got.Executions, n, "after %s searching %s", e.label, candidate)
					wantCount, err := goManager.CountChasmExecutions(ctx, count)
					require.NoError(t, err)
					gotCount, err := s.VisibilityMgr.CountChasmExecutions(ctx, count)
					require.NoError(t, err)
					requireSameMessage(t, wantCount, gotCount)
					require.EqualValues(t, n, gotCount.Count)
				}
			}
		})
	}
}
