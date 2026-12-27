package scenarios

import (
	"context"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/history/v1"
	hsvc "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type taskReadback struct {
	queues    queueReadback
	immediate []*taskReadback
	request   *admin.ListHistoryTasksRequest
	keep      []*admin.Task
	token     []byte
}

func (r *taskReadback) exercise(ctx context.Context, h hsvc.HistoryServiceClient, shard int32, ns string, run *commonpb.WorkflowExecution) error {
	fire := time.Date(2090, 1, 1, 0, 0, 0, 0, time.UTC)
	r.request = &admin.ListHistoryTasksRequest{ShardId: shard, Category: 2, BatchSize: 2, TaskRange: &history.TaskRange{
		InclusiveMinTaskKey: &history.TaskKey{FireTime: timestamppb.New(fire)},
		ExclusiveMaxTaskKey: &history.TaskKey{FireTime: timestamppb.New(fire.Add(time.Minute))},
	}}
	if err := r.check(ctx, h, nil, nil); err != nil {
		return err
	}
	add := &hsvc.AddTasksRequest{ShardId: shard}
	for i := range 5 {
		timer := &persistence.TimerTaskInfo{NamespaceId: ns, WorkflowId: run.WorkflowId, RunId: run.RunId, Version: int64(11 + i),
			TaskType: enums.TASK_TYPE_WORKFLOW_RUN_TIMEOUT, VisibilityTime: timestamppb.New(fire.Add(time.Duration(i/3) * time.Second))}
		data, err := proto.Marshal(timer)
		if err != nil {
			return err
		}
		add.Tasks = append(add.Tasks, &hsvc.AddTasksRequest_Task{CategoryId: 2, Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: data}})
	}
	if err := r.rejectBatches(ctx, h, add); err != nil {
		return err
	}
	if _, err := h.AddTasks(ctx, add); err != nil {
		return err
	}
	var all []*admin.Task
	var token []byte
	for i, size := range []int{2, 2, 1} {
		page, err := r.page(ctx, h, token)
		if err != nil || len(page.GetTasks()) != size || (len(page.GetNextPageToken()) > 0) != (i < 2) {
			return fmt.Errorf("page %d: %v %v", i, page, err)
		}
		token = page.NextPageToken
		if i == 0 {
			r.token = token
		}
		for _, task := range page.Tasks {
			n := len(all)
			want := &admin.Task{NamespaceId: ns, WorkflowId: run.WorkflowId, RunId: run.RunId, TaskId: task.TaskId,
				TaskType: enums.TASK_TYPE_WORKFLOW_RUN_TIMEOUT, Version: int64(11 + n), FireTime: timestamppb.New(fire.Add(time.Duration(n/3)*time.Second + time.Millisecond))}
			if !proto.Equal(task, want) || task.TaskId <= 0 || (n > 0 && task.TaskId <= all[n-1].TaskId) {
				return fmt.Errorf("unexpected task %d: %v want %v", n, task, want)
			}
			all = append(all, task)
		}
	}
	for _, test := range []struct {
		message string
		mutate  func(*admin.ListHistoryTasksRequest)
	}{
		{"unknown task category: 999", func(q *admin.ListHistoryTasksRequest) { q.Category = 999 }},
		{"invalid minTaskKey: task key ID must >= 0, got -1", func(q *admin.ListHistoryTasksRequest) { q.TaskRange.InclusiveMinTaskKey.TaskId = -1 }},
		{"invalid maxTaskKey: task key fire time must have unix nano value >= 0, got -1000000000", func(q *admin.ListHistoryTasksRequest) {
			q.TaskRange.ExclusiveMaxTaskKey.FireTime = timestamppb.New(time.Unix(-1, 0))
		}},
		{"invalid task range, max taskID must be specified for immediate task category", func(q *admin.ListHistoryTasksRequest) { q.Category = 1 }},
		{"invalid task range, max fire time must be specified for scheduled task category", func(q *admin.ListHistoryTasksRequest) { q.TaskRange.ExclusiveMaxTaskKey = nil }},
	} {
		q := proto.Clone(r.request).(*admin.ListHistoryTasksRequest)
		test.mutate(q)
		_, err := h.ListTasks(ctx, &hsvc.ListTasksRequest{Request: q})
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != test.message {
			return fmt.Errorf("list want %s, got %v", test.message, err)
		}
	}
	victim := all[2]
	remove := &hsvc.RemoveTaskRequest{ShardId: shard, Category: 2, TaskId: victim.TaskId, VisibilityTime: victim.FireTime}
	for _, test := range []struct {
		category int32
		id       int64
		message  string
	}{
		{999, victim.TaskId, "Invalid task category ID: 999"},
		{2, -1, "Invalid task key: task key ID must >= 0, got -1"},
	} {
		bad := proto.Clone(remove).(*hsvc.RemoveTaskRequest)
		bad.Category, bad.TaskId = test.category, test.id
		_, err := h.RemoveTask(ctx, bad)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != test.message {
			return fmt.Errorf("remove want %s, got %v", test.message, err)
		}
	}
	for range 2 {
		if _, err := h.RemoveTask(ctx, remove); err != nil {
			return err
		}
	}
	r.keep = []*admin.Task{all[0], all[1], all[3], all[4]}
	fmt.Printf("History task pages 2/2/1, removed %d twice, validated seven InvalidArgument responses\n", victim.TaskId)
	if err := r.check(ctx, h, nil, r.keep); err != nil {
		return err
	}
	if err := r.exerciseImmediate(ctx, h, shard, ns, run); err != nil {
		return err
	}
	return r.queues.exercise(ctx, h, shard, ns, run)
}

func (r *taskReadback) page(ctx context.Context, h hsvc.HistoryServiceClient, token []byte) (*admin.ListHistoryTasksResponse, error) {
	q := proto.Clone(r.request).(*admin.ListHistoryTasksRequest)
	q.NextPageToken = token
	resp, err := h.ListTasks(ctx, &hsvc.ListTasksRequest{Request: q})
	return resp.GetResponse(), err
}

func (r *taskReadback) check(ctx context.Context, h hsvc.HistoryServiceClient, token []byte, want []*admin.Task) error {
	for {
		page, err := r.page(ctx, h, token)
		if err != nil || page == nil || len(page.Tasks) != min(2, len(want)) {
			return fmt.Errorf("task readback %v remaining=%d: %v", page, len(want), err)
		}
		for _, task := range page.Tasks {
			if !proto.Equal(task, want[0]) {
				return fmt.Errorf("task %v want %v", task, want[0])
			}
			want = want[1:]
		}
		token = page.NextPageToken
		if len(token) == 0 {
			if len(want) != 0 {
				return fmt.Errorf("missing %d tasks", len(want))
			}
			return nil
		}
		if len(page.Tasks) == 0 {
			return fmt.Errorf("empty page with continuation")
		}
	}
}

func (r *taskReadback) verifyGo(ctx context.Context) error {
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	h := hsvc.NewHistoryServiceClient(conn)
	if err := r.check(ctx, h, nil, r.keep); err != nil {
		return err
	}
	if err := r.check(ctx, h, r.token, r.keep[2:]); err != nil {
		return err
	}
	for _, immediate := range r.immediate {
		if err := immediate.verifyImmediate(ctx, h); err != nil {
			return err
		}
		fmt.Printf("Go History verified immediate category %d survivors and saved token\n", immediate.request.Category)
	}
	fmt.Println("Go History verified all four survivors and resumed the original page token")
	if err := r.queues.verify(ctx, h); err != nil {
		return err
	}
	return r.queues.dlq.survivors(ctx, h)
}
