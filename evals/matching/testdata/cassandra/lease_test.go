package cassandra_test

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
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
		}
	}
	output, err := exec.CommandContext(ctx, os.Getenv("RUST_HANDOFF"), id).CombinedOutput()
	require.NoError(t, err, "%s", output)
	for initial, manager := range managers {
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
}
