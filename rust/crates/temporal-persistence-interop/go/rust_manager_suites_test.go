package tests

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	enumspb "go.temporal.io/api/enums/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/client/history/historytest"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/persistencetest"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/service/history/api/deletedlqtasks/deletedlqtaskstest"
	"go.temporal.io/server/service/history/api/getdlqtasks/getdlqtaskstest"
	"go.temporal.io/server/service/history/api/listqueues/listqueuestest"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const rustTestCluster = "rust_test_cluster"

func newGoExecutionManager(store p.ExecutionStore, serializer serialization.Serializer, logger log.Logger) p.ExecutionManager {
	return p.NewExecutionManager(store, serializer, nil, logger, dynamicconfig.GetIntPropertyFn(4*1024*1024), dynamicconfig.GetBoolPropertyFn(false))
}

func (f *rustFactory) executionManager(serializer serialization.Serializer, logger log.Logger) (p.ExecutionManager, error) {
	store, err := f.goFactory.NewExecutionStore()
	if err != nil {
		return nil, err
	}
	return newRustExecutionManager(f.rustServer, newGoExecutionManager(store, serializer, logger), serializer), nil
}

func (f *rustFactory) metadataManager(clusterName string, logger log.Logger) (p.MetadataManager, error) {
	serializer := serialization.NewSerializer()
	m, err := newRustManager(f, "MetadataManager", serializer, func() (p.MetadataManager, error) {
		store, err := f.goFactory.NewMetadataStore()
		return p.NewMetadataManagerImpl(store, serializer, logger, clusterName), err
	})
	return &rustMetadataManager{m: m}, err
}

func (f *rustFactory) clusterMetadataManager(clusterName string, logger log.Logger) (p.ClusterMetadataManager, error) {
	serializer := serialization.NewSerializer()
	m, err := newRustManager(f, "ClusterMetadataManager", serializer, func() (p.ClusterMetadataManager, error) {
		store, err := f.goFactory.NewClusterMetadataStore()
		return p.NewClusterMetadataManagerImpl(store, serializer, clusterName, logger), err
	})
	return &rustClusterMetadataManager{m: m}, err
}

// TestRustManagerSuites runs Go's suites with the Rust managers in place of the ones that the
// suites make.
func TestRustManagerSuites(t *testing.T) {
	db := selectedDatabase(t)
	taskManager := func(t *testing.T, env *rustEnv, fair bool) p.TaskManager {
		return open(t, func() (p.TaskManager, error) { return env.factory.taskManager(fair) })
	}
	executionManager := func(t *testing.T, env *rustEnv, serializer serialization.Serializer) p.ExecutionManager {
		return open(t, func() (p.ExecutionManager, error) { return env.factory.executionManager(serializer, env.logger) })
	}
	suites := map[string]func(t *testing.T, env *rustEnv){
		"Shard": func(t *testing.T, env *rustEnv) {
			s := NewShardSuite(t, open(t, env.factory.goFactory.NewShardStore), serialization.NewSerializer(), env.logger)
			s.ShardManager = open(t, env.factory.shardManager)
			suite.Run(t, s)
		},
		"ExecutionMutableState": func(t *testing.T, env *rustEnv) {
			sqlDB, err := sql.NewSQLDB(sqlplugin.DbKindMain, env.cfg, resolver.NewNoopResolver(), env.logger, metrics.NoopMetricsHandler)
			require.NoError(t, err)
			defer func() { _ = sqlDB.Close() }()
			s := NewExecutionMutableStateSuite(t, open(t, env.factory.goFactory.NewShardStore), open(t, env.factory.goFactory.NewExecutionStore), serialization.NewSerializer(), env.logger)
			s.MutableStateTableCounts = sqlMutableStateTableCounts(sqlDB)
			s.ShardManager = open(t, env.factory.shardManager)
			s.ExecutionManager = executionManager(t, env, serialization.NewSerializer())
			suite.Run(t, s)
		},
		"ExecutionMutableStateTask": func(t *testing.T, env *rustEnv) {
			s := NewExecutionMutableStateTaskSuite(t, open(t, env.factory.goFactory.NewShardStore), open(t, env.factory.goFactory.NewExecutionStore), serialization.NewSerializer(), env.logger)
			s.ShardManager = open(t, env.factory.shardManager)
			s.ExecutionManager = executionManager(t, env, &testSerializer{Serializer: serialization.NewSerializer()})
			suite.Run(t, s)
		},
		"HistoryEvents": func(t *testing.T, env *rustEnv) {
			s := NewHistoryEventsSuite(t, open(t, env.factory.goFactory.NewExecutionStore), env.logger)
			s.store = executionManager(t, env, serialization.NewSerializer())
			suite.Run(t, s)
		},
		"TaskQueue": func(t *testing.T, env *rustEnv) {
			s := NewTaskQueueSuite(t, open(t, env.factory.goFactory.NewTaskStore), env.logger)
			s.taskManager = taskManager(t, env, false)
			suite.Run(t, s)
		},
		"FairTaskQueue": func(t *testing.T, env *rustEnv) {
			s := NewTaskQueueSuite(t, open(t, env.factory.goFactory.NewFairTaskStore), env.logger)
			s.taskManager = taskManager(t, env, true)
			suite.Run(t, s)
		},
		"TaskQueueTask": func(t *testing.T, env *rustEnv) {
			s := NewTaskQueueTaskSuite(t, open(t, env.factory.goFactory.NewTaskStore), env.logger)
			s.taskManager = taskManager(t, env, false)
			suite.Run(t, s)
		},
		"TaskQueueFairTask": func(t *testing.T, env *rustEnv) {
			s := NewTaskQueueFairTaskSuite(t, open(t, env.factory.goFactory.NewFairTaskStore), env.logger)
			s.taskManager = taskManager(t, env, true)
			suite.Run(t, s)
		},
		"TaskQueueUserData": func(t *testing.T, env *rustEnv) {
			s := NewTaskQueueUserDataSuite(t, open(t, env.factory.goFactory.NewTaskStore), env.logger)
			s.taskManager = taskManager(t, env, false)
			suite.Run(t, s)
		},
		// Go's own suite also needs a manager on a store that fails.
		"HistoryTaskQueue": func(t *testing.T, env *rustEnv) {
			manager := open(t, env.factory.historyTaskQueueManager)
			for name, run := range map[string]func(*testing.T, p.HistoryTaskQueueManager){
				"ListQueues":     listqueuestest.TestInvoke,
				"EnqueueTasks":   testHistoryTaskQueueManagerEnqueueTasks,
				"DeleteTasks":    testDeleteHistoryTasks,
				"GetDLQTasks":    getdlqtaskstest.TestInvoke,
				"DeleteDLQTasks": deletedlqtaskstest.TestInvoke,
				"Client":         historytest.TestClient,
			} {
				t.Run(name, func(t *testing.T) { run(t, manager) })
			}
		},
	}
	base := func(t *testing.T, routing routing) *persistencetests.TestBase {
		b := persistencetests.NewTestBaseWithSQL(db.options())
		var factory *rustFactory
		var clusterName string
		b.AbstractDataStoreFactory = rustDataStores{routing, func(f *rustFactory, name string) { factory, clusterName = f, name }}
		cluster := b.DefaultTestCluster
		b.DefaultTestCluster = rustCluster{cluster}
		b.Setup(nil)
		b.DefaultTestCluster = cluster
		b.ShardMgr = open(t, factory.shardManager)
		b.ExecutionManager = open(t, func() (p.ExecutionManager, error) {
			return factory.executionManager(serialization.NewSerializer(), b.Logger)
		})
		b.MetadataManager = open(t, func() (p.MetadataManager, error) { return factory.metadataManager(clusterName, b.Logger) })
		b.ClusterMetadataManager = open(t, func() (p.ClusterMetadataManager, error) {
			return factory.clusterMetadataManager(clusterName, b.Logger)
		})
		b.NamespaceReplicationQueue = open(t, func() (p.NamespaceReplicationQueue, error) {
			return factory.replicationQueue(clusterName, b.Logger)
		})
		return b
	}
	for _, routing := range routings {
		for name, run := range suites {
			t.Run(string(routing)+"/"+name, func(t *testing.T) { run(t, db.start(t, routing)) })
		}
		t.Run(string(routing)+"/HistoryV2", func(t *testing.T) {
			suite.Run(t, &persistencetests.HistoryV2PersistenceSuite{TestBase: base(t, routing)})
		})
		t.Run(string(routing)+"/Metadata", func(t *testing.T) {
			suite.Run(t, &persistencetests.MetadataPersistenceSuiteV2{TestBase: base(t, routing)})
		})
		t.Run(string(routing)+"/ClusterMetadata", func(t *testing.T) {
			suite.Run(t, &persistencetests.ClusterMetadataManagerSuite{TestBase: base(t, routing)})
		})
		t.Run(string(routing)+"/Queue", func(t *testing.T) {
			suite.Run(t, &persistencetests.QueuePersistenceSuite{TestBase: base(t, routing)})
		})
	}
}

// testDeleteHistoryTasks is Go's testHistoryTaskQueueManagerDeleteTasks, which takes no interface.
func testDeleteHistoryTasks(t *testing.T, manager p.HistoryTaskQueueManager) {
	ctx := context.Background()
	key := persistencetest.GetQueueKey(t)
	_, err := manager.CreateQueue(ctx, &p.CreateQueueRequest{QueueKey: key})
	require.NoError(t, err)
	for i := range 2 {
		_, err := enqueueTask(ctx, manager, key, &tasks.WorkflowTask{TaskID: int64(i + 1)})
		require.NoError(t, err)
	}
	deleted, err := manager.DeleteTasks(ctx, &p.DeleteTasksRequest{
		QueueKey:                    key,
		InclusiveMaxMessageMetadata: p.MessageMetadata{ID: p.FirstQueueMessageID},
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), deleted.MessagesDeleted)
	response, err := manager.ReadTasks(ctx, &p.ReadTasksRequest{QueueKey: key, PageSize: 10})
	require.NoError(t, err)
	require.Len(t, response.Tasks, 1)
	require.Equal(t, int64(2), response.Tasks[0].Task.GetTaskID())
}

// addUnknownFields adds a field that no version knows to a message and all messages in it, as if a
// newer server had written them.
func addUnknownFields(m protoreflect.Message) {
	// Some random oneofs hold a nil message.
	if !m.IsValid() || m.Descriptor().ParentFile().Package() == "google.protobuf" {
		return
	}
	m.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.IsMap():
			if field.MapValue().Message() != nil {
				value.Map().Range(func(_ protoreflect.MapKey, v protoreflect.Value) bool {
					addUnknownFields(v.Message())
					return true
				})
			}
		case field.Message() == nil:
		case field.IsList():
			for i := range value.List().Len() {
				addUnknownFields(value.List().Get(i).Message())
			}
		default:
			addUnknownFields(value.Message())
		}
		return true
	})
	unknown := protowire.AppendTag(nil, 15000, protowire.BytesType)
	m.SetUnknown(protowire.AppendString(unknown, "from "+string(m.Descriptor().Name())))
}

func withUnknownFields[T proto.Message](message T) T {
	addUnknownFields(message.ProtoReflect())
	return message
}

func requireSameMessage(t *testing.T, want, got proto.Message) {
	t.Helper()
	require.True(t, proto.Equal(want, got), "want: %v\n got: %v", want, got)
}

// TestRustUnknownFields lets Rust change records with fields that it does not know. Go must find
// everything else as it was.
func TestRustUnknownFields(t *testing.T) {
	env := selectedDatabase(t).start(t, allRust)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	serializer := serialization.NewSerializer()
	stores := env.factory.goFactory
	namespaceID := uuid.NewString()
	modify := func(t *testing.T, entity string, args map[string]any) {
		require.NoError(t, env.factory.call(ctx, "ReadModifyWrite."+entity, args, nil))
	}

	shards := p.NewShardManager(open(t, stores.NewShardStore), serializer)
	const shardID = 1
	t.Run("Shard", func(t *testing.T) {
		read := func(initial *persistencespb.ShardInfo) *persistencespb.ShardInfo {
			response, err := shards.GetOrCreateShard(ctx, &p.GetOrCreateShardRequest{ShardID: shardID, InitialShardInfo: initial})
			require.NoError(t, err)
			return response.ShardInfo
		}
		want := read(withUnknownFields(RandomShardInfo(shardID, 1)))
		require.NotEmpty(t, want.ProtoReflect().GetUnknown())
		modify(t, "Shard", map[string]any{"ShardID": shardID})
		got := read(nil)
		want.RangeId++
		want.UpdateTime = got.UpdateTime
		requireSameMessage(t, want, got)
	})

	taskManager := p.NewTaskManager(open(t, stores.NewTaskStore), serializer)
	t.Run("TaskQueue", func(t *testing.T) {
		_, err := taskManager.CreateTaskQueue(ctx, &p.CreateTaskQueueRequest{
			RangeID: 1,
			TaskQueueInfo: withUnknownFields(&persistencespb.TaskQueueInfo{
				NamespaceId: namespaceID,
				Name:        "unknown-fields",
				TaskType:    enumspb.TASK_QUEUE_TYPE_ACTIVITY,
				Kind:        enumspb.TASK_QUEUE_KIND_NORMAL,
				AckLevel:    5,
				Subqueues: []*persistencespb.SubqueueInfo{
					{Key: &persistencespb.SubqueueKey{Priority: 3}, AckLevel: 5},
					{Key: &persistencespb.SubqueueKey{Priority: 1}, AckLevel: 7},
				},
				LastUpdateTime: timestamppb.Now(),
			}),
		})
		require.NoError(t, err)
		read := func() *p.GetTaskQueueResponse {
			response, err := taskManager.GetTaskQueue(ctx, &p.GetTaskQueueRequest{NamespaceID: namespaceID, TaskQueue: "unknown-fields", TaskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY})
			require.NoError(t, err)
			return response
		}
		want := read().TaskQueueInfo
		modify(t, "TaskQueue", map[string]any{"NamespaceID": namespaceID, "TaskQueue": "unknown-fields", "TaskType": enumspb.TASK_QUEUE_TYPE_ACTIVITY})
		got := read()
		want.AckLevel++
		want.Subqueues[1].AckLevel++
		want.LastUpdateTime = got.TaskQueueInfo.LastUpdateTime
		requireSameMessage(t, want, got.TaskQueueInfo)
		require.EqualValues(t, 2, got.RangeID)
	})

	t.Run("UserData", func(t *testing.T) {
		data := withUnknownFields(&persistencespb.TaskQueueUserData{
			Clock: &clockspb.HybridLogicalClock{WallClock: 10, Version: 1, ClusterId: 1},
			VersioningData: &persistencespb.VersioningData{
				VersionSets: []*persistencespb.CompatibleVersionSet{{
					SetIds:   []string{"set"},
					BuildIds: []*persistencespb.BuildId{{Id: "build", State: persistencespb.STATE_ACTIVE}},
				}},
			},
			PerType: map[int32]*persistencespb.TaskQueueTypeUserData{1: {}, 2: {}},
		})
		err := taskManager.UpdateTaskQueueUserData(ctx, &p.UpdateTaskQueueUserDataRequest{
			NamespaceID: namespaceID,
			Updates: map[string]*p.SingleTaskQueueUserDataUpdate{
				"unknown-fields": {UserData: &persistencespb.VersionedTaskQueueUserData{Data: data}},
			},
		})
		require.NoError(t, err)
		read := func() *persistencespb.VersionedTaskQueueUserData {
			response, err := taskManager.GetTaskQueueUserData(ctx, &p.GetTaskQueueUserDataRequest{NamespaceID: namespaceID, TaskQueue: "unknown-fields"})
			require.NoError(t, err)
			return response.UserData
		}
		want := read()
		modify(t, "UserData", map[string]any{"NamespaceID": namespaceID, "TaskQueue": "unknown-fields"})
		want.Version++
		want.Data.Clock.Version++
		want.Data.VersioningData.VersionSets[0].BuildIds[0].State = persistencespb.STATE_DELETED
		requireSameMessage(t, want, read())
	})

	t.Run("Namespace", func(t *testing.T) {
		manager := p.NewMetadataManagerImpl(open(t, stores.NewMetadataStore), serializer, env.logger, rustTestCluster)
		_, err := manager.CreateNamespace(ctx, &p.CreateNamespaceRequest{
			Namespace: withUnknownFields(&persistencespb.NamespaceDetail{
				Info: &persistencespb.NamespaceInfo{Id: namespaceID, Name: "unknown-fields", Data: map[string]string{"k": "v"}},
				Config: &persistencespb.NamespaceConfig{
					CustomSearchAttributeAliases: map[string]string{"Keyword01": "alias"},
				},
				ReplicationConfig: &persistencespb.NamespaceReplicationConfig{ActiveClusterName: "a", Clusters: []string{"a", "b"}},
			}),
		})
		require.NoError(t, err)
		read := func() *persistencespb.NamespaceDetail {
			response, err := manager.GetNamespace(ctx, &p.GetNamespaceRequest{ID: namespaceID})
			require.NoError(t, err)
			return response.Namespace
		}
		want := read()
		modify(t, "Namespace", map[string]any{"ID": namespaceID})
		want.ConfigVersion++
		requireSameMessage(t, want, read())
	})

	t.Run("ClusterMetadata", func(t *testing.T) {
		manager := p.NewClusterMetadataManagerImpl(open(t, stores.NewClusterMetadataStore), serializer, rustTestCluster, env.logger)
		saved, err := manager.SaveClusterMetadata(ctx, &p.SaveClusterMetadataRequest{
			ClusterMetadata: withUnknownFields(&persistencespb.ClusterMetadata{
				ClusterName:       "unknown-fields",
				ClusterId:         uuid.NewString(),
				HistoryShardCount: 4,
				IndexSearchAttributes: map[string]*persistencespb.IndexSearchAttributes{
					"index": {CustomSearchAttributes: map[string]enumspb.IndexedValueType{"attr": enumspb.INDEXED_VALUE_TYPE_KEYWORD}},
				},
			}),
		})
		require.NoError(t, err)
		require.True(t, saved)
		read := func() *persistencespb.ClusterMetadata {
			response, err := manager.GetClusterMetadata(ctx, &p.GetClusterMetadataRequest{ClusterName: "unknown-fields"})
			require.NoError(t, err)
			return response.ClusterMetadata
		}
		want := read()
		modify(t, "ClusterMetadata", map[string]any{"ClusterName": "unknown-fields"})
		want.ClusterAddress = "changed"
		requireSameMessage(t, want, read())
	})

	t.Run("Nexus", func(t *testing.T) {
		manager := p.NewNexusEndpointManager(open(t, stores.NewNexusEndpointStore), serializer, env.logger)
		id := uuid.NewString()
		_, err := manager.CreateOrUpdateNexusEndpoint(ctx, &p.CreateOrUpdateNexusEndpointRequest{
			Entry: &persistencespb.NexusEndpointEntry{
				Id: id,
				Endpoint: withUnknownFields(&persistencespb.NexusEndpoint{
					Clock:       &clockspb.HybridLogicalClock{WallClock: 10, Version: 1, ClusterId: 1},
					Spec:        &persistencespb.NexusEndpointSpec{Name: "unknown-fields"},
					CreatedTime: timestamppb.Now(),
				}),
			},
		})
		require.NoError(t, err)
		read := func() *persistencespb.NexusEndpointEntry {
			entry, err := manager.GetNexusEndpoint(ctx, &p.GetNexusEndpointRequest{ID: id})
			require.NoError(t, err)
			return entry
		}
		want := read()
		modify(t, "Nexus", map[string]any{"ID": id})
		want.Version++
		want.Endpoint.Clock.Version++
		requireSameMessage(t, want, read())
	})

	t.Run("Workflow", func(t *testing.T) {
		manager := newGoExecutionManager(open(t, stores.NewExecutionStore), serializer, env.logger)
		workflowID, runID := uuid.NewString(), uuid.NewString()
		shard, err := shards.GetOrCreateShard(ctx, &p.GetOrCreateShardRequest{ShardID: shardID})
		require.NoError(t, err)
		rangeID := shard.ShardInfo.RangeId

		branchToken := RandomBranchToken(namespaceID, workflowID, runID, manager.GetHistoryBranchUtil())
		snapshot, events := RandomSnapshot(t, namespaceID, workflowID, runID, common.FirstEventID, 1,
			enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, 1, branchToken)
		withUnknownFields(snapshot.ExecutionInfo)
		withUnknownFields(snapshot.ExecutionState)
		addToMap(snapshot.ActivityInfos)
		addToMap(snapshot.TimerInfos)
		addToMap(snapshot.ChildExecutionInfos)
		addToMap(snapshot.RequestCancelInfos)
		addToMap(snapshot.SignalInfos)
		for _, node := range snapshot.ChasmNodes {
			withUnknownFields(node.Metadata)
		}
		_, err = manager.CreateWorkflowExecution(ctx, &p.CreateWorkflowExecutionRequest{
			ShardID:             shardID,
			RangeID:             rangeID,
			Mode:                p.CreateWorkflowModeBrandNew,
			ArchetypeID:         chasm.WorkflowArchetypeID,
			NewWorkflowSnapshot: *snapshot,
			NewWorkflowEvents:   events,
		})
		require.NoError(t, err)
		read := func() *p.GetWorkflowExecutionResponse {
			response, err := manager.GetWorkflowExecution(ctx, &p.GetWorkflowExecutionRequest{
				ShardID: shardID, NamespaceID: namespaceID, WorkflowID: workflowID, RunID: runID, ArchetypeID: chasm.WorkflowArchetypeID,
			})
			require.NoError(t, err)
			return response
		}
		want := read()

		// Both must also agree on the size of what they read.
		rustResponse, err := newRustExecutionManager(env.factory.rustServer, nil, serializer).GetWorkflowExecution(ctx, &p.GetWorkflowExecutionRequest{
			ShardID: shardID, NamespaceID: namespaceID, WorkflowID: workflowID, RunID: runID, ArchetypeID: chasm.WorkflowArchetypeID,
		})
		require.NoError(t, err)
		require.Equal(t, want.MutableStateStats, rustResponse.MutableStateStats)
		requireSameMessage(t, want.State, rustResponse.State)

		modify(t, "Workflow", map[string]any{
			"ShardID": shardID, "RangeID": rangeID, "NamespaceID": namespaceID, "WorkflowID": workflowID, "RunID": runID,
			"ArchetypeID": chasm.WorkflowArchetypeID,
		})
		got := read()
		want.State.ExecutionInfo.StickyTaskQueue = "changed"
		items := want.State.ExecutionInfo.VersionHistories.Histories[0].Items
		items[len(items)-1].EventId++
		requireSameMessage(t, want.State, got.State)
		require.Equal(t, want.DBRecordVersion+1, got.DBRecordVersion)
	})
}

func addToMap[K comparable, T proto.Message](messages map[K]T) {
	for _, message := range messages {
		withUnknownFields(message)
	}
}
