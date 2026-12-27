package scenarios

import (
	"context"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	hsvc "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type directDLQ struct {
	key   *commonspb.HistoryDLQKey
	want  []*commonspb.HistoryDLQTask
	token []byte
}

func (d *directDLQ) exercise(ctx context.Context, h hsvc.HistoryServiceClient, manager persistence.HistoryTaskQueueManager, shard int32, ns string, run *commonpb.WorkflowExecution) error {
	key := persistence.QueueKey{QueueType: persistence.QueueTypeHistoryDLQ, Category: tasks.CategoryTimer, SourceCluster: "active", TargetCluster: "direct-" + run.RunId}
	d.key = &commonspb.HistoryDLQKey{TaskCategory: 2, SourceCluster: key.SourceCluster, TargetCluster: key.TargetCluster}
	if _, err := manager.CreateQueue(ctx, &persistence.CreateQueueRequest{QueueKey: key}); err != nil {
		return err
	}
	serializer := serialization.NewSerializer()
	for i := int64(0); i < 5; i++ {
		task := &tasks.UserTimerTask{WorkflowKey: definition.NewWorkflowKey(ns, run.WorkflowId, run.RunId),
			VisibilityTimestamp: time.Date(2090, 1, 1, 0, 0, 0, 0, time.UTC), TaskID: 200 + i, EventID: i + 1}
		blob, err := serializer.SerializeTask(task)
		if err != nil {
			return err
		}
		resp, err := manager.EnqueueTask(ctx, &persistence.EnqueueTaskRequest{QueueType: key.QueueType, SourceCluster: key.SourceCluster,
			TargetCluster: key.TargetCluster, SourceShardID: int(shard), Task: task})
		if err != nil || resp.Metadata.ID != i {
			return fmt.Errorf("seed DLQ message %d: %v %v", i, resp, err)
		}
		d.want = append(d.want, &commonspb.HistoryDLQTask{Metadata: &commonspb.HistoryDLQTaskMetadata{MessageId: i}, Payload: &commonspb.HistoryTask{ShardId: shard, Blob: blob}})
	}
	bad := &commonspb.HistoryDLQKey{TaskCategory: 999}
	for _, test := range []struct {
		key    *commonspb.HistoryDLQKey
		read   string
		remove string
	}{
		{bad, "Invalid task category id: 999", "Invalid task category id: 999"},
		{d.key, "Invalid PageSize.", "must supply inclusive_max_task_metadata"},
	} {
		_, err := h.GetDLQTasks(ctx, &hsvc.GetDLQTasksRequest{DlqKey: test.key})
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != test.read {
			return fmt.Errorf("GetDLQTasks want %q got %v", test.read, err)
		}
		_, err = h.DeleteDLQTasks(ctx, &hsvc.DeleteDLQTasksRequest{DlqKey: test.key})
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != test.remove {
			return fmt.Errorf("DeleteDLQTasks want %q got %v", test.remove, err)
		}
	}
	if err := d.read(ctx, h, nil, d.want); err != nil {
		return err
	}
	for _, count := range []int64{2, 0} {
		resp, err := h.DeleteDLQTasks(ctx, &hsvc.DeleteDLQTasksRequest{DlqKey: d.key, InclusiveMaxTaskMetadata: d.want[1].Metadata})
		if err != nil || resp == nil || resp.MessagesDeleted != count {
			return fmt.Errorf("DeleteDLQTasks want %d got %v %v", count, resp, err)
		}
		if err := d.survivors(ctx, h); err != nil {
			return err
		}
	}
	return nil
}

func (d *directDLQ) survivors(ctx context.Context, h hsvc.HistoryServiceClient) error {
	if err := d.read(ctx, h, nil, d.want[2:]); err != nil {
		return err
	}
	if err := d.read(ctx, h, d.token, d.want[2:]); err != nil {
		return err
	}
	fmt.Println("History DLQ verified IDs 2/3/4, shards and blobs from start and saved token")
	return nil
}

func (d *directDLQ) read(ctx context.Context, h hsvc.HistoryServiceClient, token []byte, want []*commonspb.HistoryDLQTask) error {
	for {
		page, err := h.GetDLQTasks(ctx, &hsvc.GetDLQTasksRequest{DlqKey: d.key, PageSize: 2, NextPageToken: token})
		if err != nil || page == nil || len(page.DlqTasks) != min(2, len(want)) || (len(page.NextPageToken) > 0) != (len(want) > 0) {
			return fmt.Errorf("GetDLQTasks remaining=%d got %v %v", len(want), page, err)
		}
		if len(want) == 0 {
			return nil
		}
		if len(want) == 5 {
			d.token = page.NextPageToken
		}
		for _, task := range page.DlqTasks {
			if !proto.Equal(task, want[0]) {
				return fmt.Errorf("DLQ task mismatch at %d", want[0].Metadata.MessageId)
			}
			want = want[1:]
		}
		token = page.NextPageToken
	}
}
