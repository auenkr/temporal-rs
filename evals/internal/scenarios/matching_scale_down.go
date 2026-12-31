package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	details "go.temporal.io/server/api/errordetails/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (e *Env) scaleDown(ctx context.Context, ns, name string, hosts map[string]matching.MatchingServiceClient, owners [4]string, runs []client.WorkflowRun, before string) error {
	// Require all owners to observe the same target generation, including the
	// partitions no longer selected for writes. OnlyIfLoaded avoids reviving them.
	snapshot := func(read int32, want int64) error {
		var version, total int64
		for i, addr := range owners {
			r, err := hosts[addr].DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
				NamespaceId: ns, OnlyIfLoaded: true, ReportStats: true, ReportInternalTaskQueueStatus: true,
				Versions: &tq.TaskQueueVersionSelection{Unversioned: true},
				TaskQueuePartition: &queue.TaskQueuePartition{
					TaskQueue: name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
					PartitionId: &queue.TaskQueuePartition_NormalPartitionId{NormalPartitionId: int32(i)},
				},
			})
			if err != nil {
				return err
			}
			s := r.GetScaleInfo()
			if s.GetRead() != read || s.GetWrite() != 1 || s.GetVersion() <= 0 || i > 0 && s.Version != version {
				return fmt.Errorf("partition %d expected %d/1 at generation %d, got %v", i, read, version, s)
			}
			version = s.Version
			info := r.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo()
			stats := info.GetTaskQueueStats()
			expectWork := want > 0 && int32(i) < read
			if stats == nil || (stats.ApproximateBacklogCount > 0) != expectWork {
				return fmt.Errorf("unexpected partition %d backlog %v", i, stats)
			}
			total += stats.ApproximateBacklogCount
			drained := true
			for _, q := range info.GetInternalTaskQueueStatus() {
				drained = drained && q.GetBacklogDrained()
			}
			if drained != (stats.ApproximateBacklogCount == 0) {
				return fmt.Errorf("partition %d backlog %d drained %t", i, stats.ApproximateBacklogCount, drained)
			}
		}
		if total != want {
			return fmt.Errorf("expected %d tasks, got %d", want, total)
		}
		fmt.Printf("all owners agree on %d/1 generation %d backlog %d\n", read, version, total)
		return nil
	}
	full := func() error { return snapshot(4, int64(len(runs))) }
	if err := eventually(ctx, 30*time.Second, full); err != nil {
		return err
	}
	if err := e.staleScalePoll(ctx, hosts[owners[1]], ns, name, 4, "counts are too far off"); err != nil {
		return err
	}
	// Keep the backlog through another eight-second scan, beyond the drain buffer.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(10 * time.Second):
	}
	if err := full(); err != nil {
		return err
	}
	rows, err := matchingRows(ctx, ns, name, runs, nil)
	if err != nil || rows != before {
		return fmt.Errorf("stored backlog changed during drain: %v", err)
	}
	deliver := func(batch []client.WorkflowRun) error {
		if err := e.deliverMatchingRuns(ctx, name, batch); err != nil {
			return err
		}
		for _, run := range batch {
			for _, event := range []enums.EventType{enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED} {
				if err := e.wantEvents(ctx, run, event, 1); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := deliver(runs); err != nil {
		return err
	}
	empty := func() error { return snapshot(1, 0) }
	if err := eventually(ctx, time.Minute, empty); err != nil {
		return err
	}
	if err := e.staleScalePoll(ctx, hosts[owners[1]], ns, name, 1, "partition is invalid"); err != nil {
		return err
	}
	var fresh []client.WorkflowRun
	for range 12 {
		wid := uuid.NewString()
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: wid, TaskQueue: name, WorkflowExecutionTimeout: time.Minute}, completeWorkflow, wid)
		if err != nil {
			return err
		}
		fresh = append(fresh, run)
	}
	if err := eventually(ctx, 20*time.Second, func() error { return snapshot(1, int64(len(fresh))) }); err != nil {
		return err
	}
	if err := deliver(fresh); err != nil {
		return err
	}
	return eventually(ctx, 20*time.Second, empty)
}

func (e *Env) staleScalePoll(ctx context.Context, svc matching.MatchingServiceClient, ns, name string, read int32, reason string) error {
	header, err := proto.Marshal(&queue.ClientPartitionCounts{Read: 100, Write: 100})
	if err != nil {
		return err
	}
	poll, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(ctx, "pcnt-bin", string(header)), 5*time.Second)
	defer cancel()
	var trailer metadata.MD
	_, err = svc.PollWorkflowTaskQueue(poll, &matching.PollWorkflowTaskQueueRequest{
		NamespaceId: ns, PollerId: uuid.NewString(),
		PollRequest: &wf.PollWorkflowTaskQueueRequest{
			Namespace: e.Namespace, Identity: "stale-child", TaskQueue: &tq.TaskQueue{Name: "/_sys/" + name + "/1", Kind: enums.TASK_QUEUE_KIND_NORMAL},
		},
	}, grpc.Trailer(&trailer))
	st := status.Convert(err)
	if st.Code() != codes.Aborted || st.Message() != reason || len(st.Details()) != 1 {
		return fmt.Errorf("expected stale child poll %q, got %v", reason, err)
	}
	if _, ok := st.Details()[0].(*details.StalePartitionCountsFailure); !ok {
		return fmt.Errorf("unexpected stale child details %v", st.Details())
	}
	var counts queue.ClientPartitionCounts
	values := trailer.Get("pcnt-bin")
	if len(values) != 1 || proto.Unmarshal([]byte(values[0]), &counts) != nil || counts.Read != read || counts.Write != 1 {
		return fmt.Errorf("expected child trailer %d/1, got %q", read, values)
	}
	fmt.Printf("verified stale child poll %q trailer %v\n", reason, &counts)
	return nil
}
