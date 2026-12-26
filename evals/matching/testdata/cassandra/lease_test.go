package cassandra_test

import (
	"context"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	commongocql "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestMatchingLeaseHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	serializer := serialization.NewSerializer()
	cfg := config.Cassandra{Hosts: "127.0.0.1", Port: 9042, Keyspace: "matching_test"}
	logger := log.NewNoopLogger()
	session, err := commongocql.NewSession(func() (*gocql.ClusterConfig, error) {
		return commongocql.NewCassandraCluster(cfg, resolver.NewNoopResolver())
	}, logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	factory := cassandra.NewFactoryFromSession(cfg, "test", logger, session, serializer)
	defer factory.Close()
	classic, err := factory.NewTaskStore()
	require.NoError(t, err)
	fair, err := factory.NewFairTaskStore()
	require.NoError(t, err)
	managers := map[int64]persistence.TaskManager{
		10: persistence.NewTaskManager(classic, serializer),
		20: persistence.NewTaskManager(fair, serializer),
	}
	id := uuid.NewString()
	nexus, err := factory.NewNexusEndpointStore()
	require.NoError(t, err)
	payload := &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte("go")}
	require.NoError(t, nexus.CreateOrUpdateNexusEndpoint(ctx, &persistence.InternalCreateOrUpdateNexusEndpointRequest{Endpoint: persistence.InternalNexusEndpoint{ID: id, Data: payload}}))
	replication, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	require.NoError(t, err)
	metadata, err := serializer.QueueMetadataToBlob(&persistencespb.QueueMetadata{})
	require.NoError(t, err)
	require.NoError(t, replication.Init(ctx, metadata))
	require.NoError(t, replication.EnqueueMessage(ctx, payload))
	_, err = replication.EnqueueMessageToDLQ(ctx, payload)
	require.NoError(t, err)
	dir := t.TempDir()
	users := &persistence.UpdateTaskQueueUserDataRequest{NamespaceID: id, Updates: map[string]*persistence.SingleTaskQueueUserDataUpdate{}}
	for _, name := range []string{"alpha", "beta"} {
		users.Updates[name] = &persistence.SingleTaskQueueUserDataUpdate{UserData: &persistencespb.VersionedTaskQueueUserData{Data: &persistencespb.TaskQueueUserData{}}, BuildIdsAdded: []string{"old"}}
	}
	require.NoError(t, managers[10].UpdateTaskQueueUserData(ctx, users))
	read := func(initial int64) *persistence.GetTasksRequest {
		return &persistence.GetTasksRequest{NamespaceID: id, TaskQueue: "go-normal", TaskType: 1, InclusiveMinPass: initial/10 - 1, ExclusiveMaxTaskID: math.MaxInt64, PageSize: 1, Subqueue: 2}
	}
	names := []string{"go-normal", "go-sticky", "go-exclusive"}
	checkTTL := func(initial int64, name string, updated bool) {
		t.Helper()
		table := map[int64]string{10: "tasks", 20: "tasks_v2"}[initial]
		query := "SELECT ttl(range_id), ttl(task_queue), ttl(task_queue_encoding) FROM " + table +
			" WHERE namespace_id = ? AND task_queue_name = ? AND task_queue_type = 1 AND type = 1"
		var lease, data, encoding int
		require.NoError(t, session.Query(query, id, name).WithContext(ctx).Scan(&lease, &data, &encoding))
		require.Equal(t, lease, data)
		require.Equal(t, lease, encoding)
		if updated && initial == 10 && name == "go-sticky" {
			require.Positive(t, lease)
			require.LessOrEqual(t, lease, 3601)
		} else {
			require.Zero(t, lease)
		}
	}
	for initial, manager := range managers {
		for _, name := range names {
			info := &persistencespb.TaskQueueInfo{
				NamespaceId: id, Name: name, TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				Kind: enumspb.TASK_QUEUE_KIND_NORMAL, AckLevel: 37, LastUpdateTime: timestamppb.Now(),
			}
			if name != "go-normal" {
				info.Kind = enumspb.TASK_QUEUE_KIND_STICKY
				info.ExpiryTime = timestamppb.New(time.Now().Add(time.Hour))
			}
			if name == "go-exclusive" {
				info.ExclusiveWorkerAssignment = &persistencespb.ExclusiveWorkerAssignment{WorkflowId: "exclusive"}
			}
			_, err := manager.CreateTaskQueue(ctx, &persistence.CreateTaskQueueRequest{RangeID: initial - 1, TaskQueueInfo: info})
			require.NoError(t, err)
			checkTTL(initial, name, false)
			_, err = manager.UpdateTaskQueue(ctx, &persistence.UpdateTaskQueueRequest{
				TaskQueueInfo: info, PrevRangeID: initial - 1, RangeID: initial,
			})
			require.NoError(t, err)
			checkTTL(initial, name, true)
			if name == "go-normal" {
				pass := initial/10 - 1
				create := &persistence.CreateTasksRequest{TaskQueueInfo: &persistence.PersistedTaskQueueInfo{Data: info, RangeID: initial}}
				for _, taskID := range []int64{1, 2, 3, 4} {
					create.Tasks = append(create.Tasks, &persistencespb.AllocatedTaskInfo{TaskId: taskID, TaskPass: pass, Data: &persistencespb.TaskInfo{WorkflowId: "from-go"}})
					create.Subqueues = append(create.Subqueues, 2)
				}
				_, err = manager.CreateTasks(ctx, create)
				require.NoError(t, err)
				first, err := manager.GetTasks(ctx, read(initial))
				require.NoError(t, err)
				require.Len(t, first.Tasks, 1)
				require.EqualValues(t, 1, first.Tasks[0].TaskId)
				require.NotEmpty(t, first.NextPageToken)
				require.NoError(t, os.WriteFile(filepath.Join(dir, tableName(initial)), first.NextPageToken, 0600))
			}
		}
	}
	output, err := exec.CommandContext(ctx, os.Getenv("RUST_HANDOFF"), id, dir).CombinedOutput()
	require.NoError(t, err, "%s", output)
	user, err := managers[20].GetTaskQueueUserData(ctx, &persistence.GetTaskQueueUserDataRequest{NamespaceID: id, TaskQueue: "alpha"})
	require.NoError(t, err)
	require.EqualValues(t, 2, user.UserData.Version)
	endpoint, err := nexus.GetNexusEndpoint(ctx, &persistence.GetNexusEndpointRequest{ID: id})
	require.NoError(t, err)
	require.EqualValues(t, 2, endpoint.Version)
	require.Equal(t, []byte("rust"), endpoint.Data.Data)
	messages, err := replication.ReadMessages(ctx, -1, 10)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	require.Equal(t, []byte("rust"), messages[1].Data)
	acks, err := replication.GetAckLevels(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, acks.Version)
	levels, err := serializer.QueueMetadataFromBlob(acks.Blob)
	require.NoError(t, err)
	require.EqualValues(t, 42, levels.ClusterAckLevels["west"])
	dead, _, err := replication.ReadMessagesFromDLQ(ctx, -1, 10, 10, nil)
	require.NoError(t, err)
	require.Len(t, dead, 1)
	require.Equal(t, []byte("rust"), dead[0].Data)
	for build, name := range map[string]string{"old": "beta", "new": "alpha"} {
		queues, err := managers[10].GetTaskQueuesByBuildId(ctx, &persistence.GetTaskQueuesByBuildIdRequest{NamespaceID: id, BuildID: build})
		require.NoError(t, err)
		require.Equal(t, []string{name}, queues)
	}
	for initial, manager := range managers {
		request := read(initial)
		ttlQuery := "SELECT ttl(task) FROM " + tableName(initial) + " WHERE namespace_id=? AND task_queue_name='go-normal' AND task_queue_type=1 AND type=12"
		var ttl int
		require.NoError(t, session.Query(ttlQuery, id).WithContext(ctx).Scan(&ttl))
		if initial == 10 {
			require.Positive(t, ttl)
			require.LessOrEqual(t, ttl, 3601)
		} else {
			require.Zero(t, ttl)
		}
		request.NextPageToken, err = os.ReadFile(filepath.Join(dir, tableName(initial)))
		require.NoError(t, err)
		page, err := manager.GetTasks(ctx, request)
		require.NoError(t, err)
		require.Len(t, page.Tasks, 1)
		require.EqualValues(t, 3, page.Tasks[0].TaskId)
		request.NextPageToken = nil
		request.PageSize = 100
		page, err = manager.GetTasks(ctx, request)
		require.NoError(t, err)
		require.Len(t, page.Tasks, 3)
		require.EqualValues(t, 3, page.Tasks[0].TaskId)
		require.EqualValues(t, 4, page.Tasks[1].TaskId)
		require.EqualValues(t, 5, page.Tasks[2].TaskId)
		require.Equal(t, "from-rust", page.Tasks[2].Data.WorkflowId)
		for _, name := range names {
			checkTTL(initial, name, true)
			queue, err := manager.GetTaskQueue(ctx, &persistence.GetTaskQueueRequest{
				NamespaceID: id, TaskQueue: name, TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			})
			require.NoError(t, err)
			require.Equal(t, initial+1, queue.RangeID)
			require.EqualValues(t, 83, queue.TaskQueueInfo.AckLevel)
			if name == "go-exclusive" {
				require.Equal(t, "exclusive", queue.TaskQueueInfo.GetExclusiveWorkerAssignment().GetWorkflowId())
			}
			_, err = manager.UpdateTaskQueue(ctx, &persistence.UpdateTaskQueueRequest{
				TaskQueueInfo: queue.TaskQueueInfo, PrevRangeID: initial, RangeID: initial + 2,
			})
			require.ErrorAs(t, err, new(*persistence.ConditionFailedError))
			if name == "go-normal" {
				_, err = manager.UpdateTaskQueue(ctx, &persistence.UpdateTaskQueueRequest{TaskQueueInfo: queue.TaskQueueInfo, PrevRangeID: initial + 1, RangeID: initial + 2})
				require.NoError(t, err)
			}
		}
		get := &persistence.GetTaskQueueRequest{NamespaceID: id, TaskQueue: "rust-created", TaskType: enumspb.TASK_QUEUE_TYPE_ACTIVITY}
		created, err := manager.GetTaskQueue(ctx, get)
		require.NoError(t, err)
		require.Equal(t, initial, created.RangeID)
		require.EqualValues(t, 123, created.TaskQueueInfo.AckLevel)
		get.TaskQueue = "rust-deleted"
		_, err = manager.GetTaskQueue(ctx, get)
		require.ErrorAs(t, err, new(*serviceerror.NotFound))
		t.Logf("lease %d: Go -> Rust -> Go and Rust -> Go passed", initial)
	}
	output, err = exec.CommandContext(ctx, os.Getenv("RUST_HANDOFF"), id, dir, "restart").CombinedOutput()
	require.NoError(t, err, "%s", output)
}

func tableName(initial int64) string {
	if initial == 10 {
		return "tasks"
	}
	return "tasks_v2"
}
