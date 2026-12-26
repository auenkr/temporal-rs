package cassandra_test

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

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
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestMatchingLeaseHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	serializer := serialization.NewSerializer()
	factory := cassandra.NewFactory(config.Cassandra{
		Hosts: "127.0.0.1", Port: 9042, Keyspace: "matching_test",
	}, resolver.NewNoopResolver(), "test", log.NewNoopLogger(), metrics.NoopMetricsHandler, serializer)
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
	for initial, manager := range managers {
		for _, name := range []string{"go-normal", "go-sticky"} {
			info := &persistencespb.TaskQueueInfo{
				NamespaceId: id, Name: name, TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				Kind: enumspb.TASK_QUEUE_KIND_NORMAL, AckLevel: 37, LastUpdateTime: timestamppb.Now(),
			}
			if name == "go-sticky" {
				info.Kind = enumspb.TASK_QUEUE_KIND_STICKY
				info.ExpiryTime = timestamppb.New(time.Now().Add(time.Hour))
			}
			_, err := manager.CreateTaskQueue(ctx, &persistence.CreateTaskQueueRequest{RangeID: initial, TaskQueueInfo: info})
			require.NoError(t, err)
		}
	}
	output, err := exec.CommandContext(ctx, os.Getenv("RUST_HANDOFF"), id).CombinedOutput()
	require.NoError(t, err, "%s", output)
	for initial, manager := range managers {
		for _, name := range []string{"go-normal", "go-sticky"} {
			queue, err := manager.GetTaskQueue(ctx, &persistence.GetTaskQueueRequest{
				NamespaceID: id, TaskQueue: name, TaskType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			})
			require.NoError(t, err)
			require.Equal(t, initial+1, queue.RangeID)
			require.EqualValues(t, 83, queue.TaskQueueInfo.AckLevel)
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
