package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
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

func describeQueueModes(ctx context.Context, ns string, goAPI wf.WorkflowServiceClient, c *cluster.Cluster) error {
	conn, err := grpc.NewClient("passthrough:///"+signalRustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	rustAPI := wf.NewWorkflowServiceClient(conn)
	if os.Getenv("EVALS_GAP_RESTART") == "true" {
		owner := cluster.Go
		for _, next := range []string{cluster.Go, cluster.Rust, cluster.Rust, cluster.Go} {
			if err := gapRestart(ctx, c, ns, owner, next, goAPI, rustAPI, nil); err != nil {
				return fmt.Errorf("gap %s to %s: %w", owner, next, err)
			}
			owner = next
		}
		return nil
	}
	if os.Getenv("EVALS_MID_DRAIN") == "true" {
		owner := cluster.Go
		for _, replacements := range [][]string{
			{cluster.Go, cluster.Go, cluster.Go},
			{cluster.Rust, cluster.Go, cluster.Rust},
			{cluster.Rust, cluster.Rust, cluster.Rust},
			{cluster.Go, cluster.Rust, cluster.Go},
		} {
			if err := multipartQueue(ctx, ns, owner, goAPI, rustAPI, c, replacements); err != nil {
				return fmt.Errorf("initial owner=%s replacements=%v: %w", owner, replacements, err)
			}
			owner = replacements[len(replacements)-1]
		}
		return nil
	}
	oracle := make(map[int]*wf.DescribeTaskQueueResponse)
	for _, owner := range []string{cluster.Go, cluster.Rust} {
		if owner == cluster.Rust {
			if err := c.SwapMatching(ctx, owner); err != nil {
				return err
			}
			for _, api := range []wf.WorkflowServiceClient{goAPI, rustAPI} {
				if err := waitForQueuePeer(ctx, ns, api); err != nil {
					return err
				}
			}
		}
		if err := compareQueueModes(ctx, ns, goAPI, rustAPI, owner, oracle); err != nil {
			return err
		}
		if os.Getenv("EVALS_MULTIPART_QUEUE") == "true" {
			if err := multipartQueue(ctx, ns, owner, goAPI, rustAPI, c, nil); err != nil {
				return fmt.Errorf("%s Matching: %w", owner, err)
			}
		}
		if os.Getenv("EVALS_POPULATED_QUEUE") == "true" {
			if err := populatedQueue(ctx, ns, owner, goAPI, rustAPI); err != nil {
				return fmt.Errorf("%s Matching: %w", owner, err)
			}
		}
	}
	return nil
}

func compareQueueModes(ctx context.Context, ns string, goAPI, rustAPI wf.WorkflowServiceClient, owner string, oracle map[int]*wf.DescribeTaskQueueResponse) error {
	root := "describe-" + uuid.NewString()
	partition := "/_sys/" + root + "/1"
	for i, tc := range []struct {
		name string
		mode enums.DescribeTaskQueueMode
		kind enums.TaskQueueType
	}{
		{root, 0, 0}, {root, 0, enums.TASK_QUEUE_TYPE_ACTIVITY},
		{partition, 0, 0}, {partition, 1, 0}, {partition, 99, 0}, {partition, -1, 0},
		{root, 99, 0}, {root, -1, enums.TASK_QUEUE_TYPE_ACTIVITY},
		{root, 1, 0}, {root, 1, 99}, {root, 0, 99}, {root, 99, 99},
	} {
		req := &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &tq.TaskQueue{Name: tc.name}, ApiMode: tc.mode, TaskQueueType: tc.kind, IncludeTaskQueueStatus: true}
		if tc.mode == 1 {
			req.ReportStats, req.ReportPollers = true, true
		}
		want, goErr := goAPI.DescribeTaskQueue(ctx, proto.CloneOf(req))
		got, rustErr := rustAPI.DescribeTaskQueue(ctx, proto.CloneOf(req))
		if tc.name == partition && tc.mode != 0 {
			if status.Code(goErr) != codes.InvalidArgument || status.Code(rustErr) != codes.InvalidArgument ||
				status.Convert(goErr).Message() != "task queue name cannot start with reserved prefix /_sys/" || status.Convert(goErr).Message() != status.Convert(rustErr).Message() {
				return fmt.Errorf("partition mode=%d Go=%v Rust=%v", tc.mode, goErr, rustErr)
			}
		} else if goErr != nil || rustErr != nil || !proto.Equal(want, got) {
			return fmt.Errorf("mode=%d kind=%d Go=%v (%v) Rust=%v (%v)", tc.mode, tc.kind, want, goErr, got, rustErr)
		}
		if goErr == nil {
			if tc.mode == 1 {
				types := want.GetVersionsInfo()[""].GetTypesInfo()
				if len(types) != 2 || types[1].GetStats() == nil || types[2].GetStats() == nil {
					return fmt.Errorf("enhanced response missing workflow or activity stats: %v", want)
				}
			} else if want.GetTaskQueueStatus() == nil {
				return fmt.Errorf("missing legacy status: %v", want)
			}
			if owner == cluster.Go {
				oracle[i] = want
			} else if !proto.Equal(oracle[i], got) {
				return fmt.Errorf("mode=%d kind=%d Go Matching=%v Rust Matching=%v", tc.mode, tc.kind, oracle[i], got)
			}
		}
		fmt.Printf("Describe queue matching=%s partition=%t mode=%d type=%d code=%s\n", owner, tc.name == partition, tc.mode, tc.kind, status.Code(goErr))
	}
	return nil
}

// Frontends may still have a failed connection to the previous Matching process.
// Probe a separate queue so none of the measured requests need retries.
func waitForQueuePeer(ctx context.Context, ns string, api wf.WorkflowServiceClient) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req := &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &tq.TaskQueue{Name: "probe-" + uuid.NewString()}}
	for {
		_, err := api.DescribeTaskQueue(ctx, req)
		if status.Code(err) != codes.Unavailable {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("Matching replacement unavailable: %w", err)
		case <-time.After(250 * time.Millisecond):
		}
	}
}
