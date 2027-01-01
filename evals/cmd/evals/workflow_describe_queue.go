package main

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func describeQueueModes(ctx context.Context, ns string, goAPI wf.WorkflowServiceClient) error {
	conn, err := grpc.NewClient("passthrough:///"+signalRustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	rustAPI := wf.NewWorkflowServiceClient(conn)
	root := "describe-" + uuid.NewString()
	partition := "/_sys/" + root + "/1"
	for _, tc := range []struct {
		name string
		mode enums.DescribeTaskQueueMode
		kind enums.TaskQueueType
	}{
		{root, 0, 0}, {root, 0, enums.TASK_QUEUE_TYPE_ACTIVITY},
		{partition, 0, 0}, {partition, 1, 0}, {partition, 99, 0}, {partition, -1, 0},
		{root, 99, 0}, {root, -1, enums.TASK_QUEUE_TYPE_ACTIVITY},
	} {
		req := &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &tq.TaskQueue{Name: tc.name}, ApiMode: tc.mode, TaskQueueType: tc.kind, IncludeTaskQueueStatus: true}
		want, goErr := goAPI.DescribeTaskQueue(ctx, proto.CloneOf(req))
		got, rustErr := rustAPI.DescribeTaskQueue(ctx, proto.CloneOf(req))
		if tc.name == partition && tc.mode != 0 {
			if status.Code(goErr) != codes.InvalidArgument || status.Code(rustErr) != codes.InvalidArgument ||
				status.Convert(goErr).Message() != "task queue name cannot start with reserved prefix /_sys/" || status.Convert(goErr).Message() != status.Convert(rustErr).Message() {
				return fmt.Errorf("partition mode=%d Go=%v Rust=%v", tc.mode, goErr, rustErr)
			}
		} else if goErr != nil || rustErr != nil || want.GetTaskQueueStatus() == nil || !proto.Equal(want, got) {
			return fmt.Errorf("mode=%d kind=%d Go=%v (%v) Rust=%v (%v)", tc.mode, tc.kind, want, goErr, got, rustErr)
		}
		fmt.Printf("Describe queue partition=%t mode=%d type=%d code=%s\n", tc.name == partition, tc.mode, tc.kind, status.Code(goErr))
	}
	return nil
}
