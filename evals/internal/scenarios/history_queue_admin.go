package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	hsvc "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (r *taskReadback) rejectBatches(ctx context.Context, h hsvc.HistoryServiceClient, add *hsvc.AddTasksRequest) error {
	large := make([]*hsvc.AddTasksRequest_Task, 1001)
	for i := range large {
		large[i] = add.Tasks[0]
	}
	for _, test := range []struct {
		batch   []*hsvc.AddTasksRequest_Task
		message string
	}{
		{nil, "No tasks in request"},
		{large, "Too many tasks in request: 1001 > 1000"},
		{[]*hsvc.AddTasksRequest_Task{add.Tasks[0], {CategoryId: 999}}, "Invalid task category id: 999"},
		{[]*hsvc.AddTasksRequest_Task{add.Tasks[0], {CategoryId: 2}}, "Task blob is nil at index: 1"},
	} {
		_, err := h.AddTasks(ctx, &hsvc.AddTasksRequest{ShardId: add.ShardId, Tasks: test.batch})
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != test.message {
			return fmt.Errorf("AddTasks want %q got %v", test.message, err)
		}
		if err := r.check(ctx, h, nil, nil); err != nil {
			return fmt.Errorf("after rejected batch %q: %w", test.message, err)
		}
	}
	fmt.Println("AddTasks rejected four invalid batches without writing a valid prefix")
	return nil
}

type queueReadback struct {
	dlq   directDLQ
	want  map[string]int64
	pages []*hsvc.ListQueuesResponse
}

func (q *queueReadback) exercise(ctx context.Context, h hsvc.HistoryServiceClient, shard int32, ns string, run *commonpb.WorkflowExecution) error {
	db := os.Getenv("DBNAME")
	if os.Getenv("GITHUB_ACTIONS") != "true" || (db != "temporal_baseline" && db != "temporal_rust_history") ||
		os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || os.Getenv("SQL_USER") != "temporal" {
		return fmt.Errorf("History queues require disposable Actions PostgreSQL")
	}
	serializer := serialization.NewSerializer()
	factory := sql.NewFactory(config.SQL{
		PluginName: "postgres12", DatabaseName: db, User: "temporal", Password: os.Getenv("SQL_PASSWORD"),
		ConnectAddr: "127.0.0.1:5432", ConnectProtocol: "tcp", MaxConns: 2, MaxIdleConns: 2,
	}, resolver.NewNoopResolver(), "active", log.NewNoopLogger(), metrics.NoopMetricsHandler, serializer)
	defer factory.Close()
	store, err := factory.NewQueueV2()
	if err != nil {
		return err
	}
	manager := persistence.NewHistoryTaskQueueManager(store, serializer)
	defer manager.Close()
	if err := q.dlq.exercise(ctx, h, manager, shard, ns, run); err != nil {
		return err
	}
	q.want = make(map[string]int64)
	for _, count := range []int64{0, 1, 3} {
		key := persistence.QueueKey{QueueType: persistence.QueueTypeHistoryNormal, Category: tasks.CategoryTimer, SourceCluster: "active", TargetCluster: fmt.Sprintf("history-eval-%d-%s", count, run.RunId)}
		if _, err := manager.CreateQueue(ctx, &persistence.CreateQueueRequest{QueueKey: key}); err != nil {
			return err
		}
		q.want[key.GetQueueName()] = count
		for i := range count {
			resp, err := manager.EnqueueTask(ctx, &persistence.EnqueueTaskRequest{
				QueueType: key.QueueType, SourceCluster: key.SourceCluster, TargetCluster: key.TargetCluster, SourceShardID: int(shard),
				Task: &tasks.UserTimerTask{WorkflowKey: definition.NewWorkflowKey(ns, run.WorkflowId, run.RunId),
					VisibilityTimestamp: time.Date(2090, 1, 1, 0, 0, 0, 0, time.UTC), TaskID: 100 + i, EventID: i + 1},
			})
			if err != nil || resp.Metadata.ID != i {
				return fmt.Errorf("seed message %d: %v %v", i, resp, err)
			}
		}
	}
	for _, test := range []struct {
		size    int32
		token   []byte
		message string
	}{
		{0, nil, "Invalid PageSize."},
		{-1, nil, "Invalid PageSize."},
		{2, []byte{0, 0xff}, "Invalid pagination token."},
		{2, persistence.GetNextPageTokenForListQueues(-1), "Invalid pagination token."},
	} {
		_, err := h.ListQueues(ctx, &hsvc.ListQueuesRequest{QueueType: int32(persistence.QueueTypeHistoryNormal), PageSize: test.size, NextPageToken: test.token})
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != test.message {
			return fmt.Errorf("ListQueues want %q got %v", test.message, err)
		}
	}
	if err := q.verify(ctx, h); err != nil {
		return err
	}
	return q.verify(ctx, h)
}

func (q *queueReadback) verify(ctx context.Context, h hsvc.HistoryServiceClient) error {
	seen := make(map[string]bool)
	var token []byte
	for index, size := range []int{2, 1, 0} {
		page, err := h.ListQueues(ctx, &hsvc.ListQueuesRequest{QueueType: int32(persistence.QueueTypeHistoryNormal), PageSize: 2, NextPageToken: token})
		if err != nil || page == nil || len(page.Queues) != size {
			return fmt.Errorf("ListQueues page %d: %v %v", index, page, err)
		}
		for _, info := range page.Queues {
			count, found := q.want[info.QueueName]
			if !found || seen[info.QueueName] || info.MessageCount != count || info.LastMessageId != count-1 {
				return fmt.Errorf("unexpected queue %v", info)
			}
			seen[info.QueueName] = true
		}
		var expected []byte
		if size > 0 {
			expected = persistence.GetNextPageTokenForListQueues(int64(len(seen)))
		}
		if !bytes.Equal(page.NextPageToken, expected) {
			return fmt.Errorf("ListQueues token %x want %x", page.NextPageToken, expected)
		}
		if len(q.pages) == index {
			q.pages = append(q.pages, page)
		} else if !proto.Equal(page, q.pages[index]) {
			return fmt.Errorf("ListQueues page %d changed on retry or takeover", index)
		}
		token = q.pages[index].NextPageToken
	}
	fmt.Println("ListQueues verified 2/1/0 pages, pinned tokens, counts 0/1/3 and last IDs -1/0/2")
	return nil
}
