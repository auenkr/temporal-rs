package scenarios

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	details "go.temporal.io/server/api/errordetails/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Record only successful public poll responses carrying a task. History may
// have recorded a start even when the response never reached the SDK.
type drainReceipts struct {
	mu     sync.Mutex
	starts map[string][]int64
}

func (d *drainReceipts) intercept(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	err := invoke(ctx, method, req, reply, conn, opts...)
	poll, ok := req.(*wf.PollWorkflowTaskQueueRequest)
	if !ok {
		return err
	}
	task := reply.(*wf.PollWorkflowTaskQueueResponse)
	if err == nil && len(task.GetTaskToken()) != 0 {
		id := task.GetWorkflowExecution().GetRunId()
		d.mu.Lock()
		d.starts[id] = append(d.starts[id], task.StartedEventId)
		d.mu.Unlock()
		fmt.Println("SDK poll receipt", dispatchKey(id), task.StartedEventId, task.Attempt, poll.GetTaskQueue().GetKind(), dispatchKey(poll.WorkerInstanceKey))
	}
	return err
}

func (d *drainReceipts) check(run client.WorkflowRun, want ...int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if got := d.starts[run.GetRunID()]; !slices.Equal(got, want) {
		return fmt.Errorf("run %s SDK received started events %v, expected %v", dispatchKey(run.GetRunID()), got, want)
	}
	return nil
}

func (e *Env) scaleDown(ctx context.Context, ns, name string, hosts map[string]matching.MatchingServiceClient, owners *[4]string, runs []client.WorkflowRun, before string, failover func(*matching.PollWorkflowTaskQueueRequest) error) error {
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
	var retry *matching.PollWorkflowTaskQueueRequest
	if failover != nil {
		retry = &matching.PollWorkflowTaskQueueRequest{
			NamespaceId: ns, PollerId: uuid.NewString(),
			PollRequest: &wf.PollWorkflowTaskQueueRequest{
				Namespace: e.Namespace, Identity: "drain-retry", TaskQueue: &tq.TaskQueue{Name: "/_sys/" + name + "/1", Kind: enums.TASK_QUEUE_KIND_NORMAL},
			},
		}
		if err := failover(retry); err != nil {
			return err
		}
	}
	// Keep the backlog through another eight-second scan, beyond the drain buffer.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(10 * time.Second):
	}
	if retry == nil {
		if err := full(); err != nil {
			return err
		}
	} else {
		// A newly acquired queue can have a zero estimate. Check the actual
		// stored identities below and require the child to remain readable.
		if err := e.staleScalePoll(ctx, hosts[owners[1]], ns, name, 4, "counts are too far off"); err != nil {
			return err
		}
	}
	rows, err := matchingRows(ctx, ns, name, runs, nil)
	if err != nil || rows != before {
		return fmt.Errorf("stored backlog changed during drain: %v", err)
	}
	if retry != nil {
		if err := e.retryDrainPoll(ctx, hosts[owners[1]], retry, runs); err != nil {
			return err
		}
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
	waves := 1
	if retry != nil {
		waves = 8
	}
	for wave := range waves {
		fmt.Println("post-drain SDK wave", wave)
		if err := e.freshDrainWave(ctx, name, snapshot, deliver); err != nil {
			return err
		}
	}
	if retry != nil {
		if err := e.sequentialDrainPolls(ctx, name); err != nil {
			return err
		}
		if err := e.matchingScheduleControl(ctx); err != nil {
			return err
		}
	}
	return eventually(ctx, 20*time.Second, empty)
}

func (e *Env) freshDrainWave(ctx context.Context, name string, snapshot func(int32, int64) error, deliver func([]client.WorkflowRun) error) error {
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
	err := deliver(fresh)
	if e.drainPolls != nil {
		for _, run := range fresh {
			if receiptErr := e.drainPolls.check(run, 3); receiptErr != nil {
				return fmt.Errorf("%w (delivery check: %v)", receiptErr, err)
			}
		}
	}
	return err
}

func (e *Env) sequentialDrainPolls(ctx context.Context, name string) error {
	// Exercise the public poll path separately from the SDK's concurrent
	// pollers. A lost response must not be hidden by a later SDK retry.
	for range 12 {
		wid := uuid.NewString()
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: wid, TaskQueue: name, WorkflowExecutionTimeout: time.Minute}, completeWorkflow, wid)
		if err != nil {
			return err
		}
		bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
		task, err := e.pollWorkflow(bounded, name)
		cancel()
		if err != nil {
			return err
		}
		if err := e.isFirstDelivery(run, task.WorkflowExecution, task.Attempt); err != nil {
			return err
		}
		if err := e.finishDrainTask(ctx, run, task.TaskToken, "transfer-eval"); err != nil {
			return err
		}
		for _, event := range []enums.EventType{enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED} {
			if err := e.wantEvents(ctx, run, event, 1); err != nil {
				return err
			}
		}
	}
	fmt.Println("verified 12 sequential public polls after SDK drain")
	return nil
}

func (e *Env) retryDrainPoll(ctx context.Context, svc matching.MatchingServiceClient, req *matching.PollWorkflowTaskQueueRequest, runs []client.WorkflowRun) error {
	bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	task, err := svc.PollWorkflowTaskQueue(bounded, req)
	if err != nil {
		return fmt.Errorf("retry on surviving owner: %w", err)
	}
	exec := task.GetWorkflowExecution()
	for _, run := range runs {
		if run.GetID() != exec.GetWorkflowId() || run.GetRunID() != exec.GetRunId() {
			continue
		}
		if task.GetAttempt() != 1 || len(task.GetTaskToken()) == 0 {
			return fmt.Errorf("invalid retry delivery for %v attempt %d", exec, task.GetAttempt())
		}
		if err := e.finishDrainTask(ctx, run, task.TaskToken, req.PollRequest.Identity); err != nil {
			return err
		}
		fmt.Println("survivor poll retry", req.PollerId, "first attempt", run.GetRunID())
		return nil
	}
	return fmt.Errorf("retry returned unknown workflow %v", exec)
}

func (e *Env) finishDrainTask(ctx context.Context, run client.WorkflowRun, token []byte, identity string) error {
	result, err := converter.GetDefaultDataConverter().ToPayloads("completed:" + run.GetID())
	if err != nil {
		return err
	}
	_, err = e.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: e.Namespace, TaskToken: token, Identity: identity,
		Commands: []*command.Command{{
			CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{Result: result},
			},
		}},
	})
	if err != nil {
		return err
	}
	return wantResult(ctx, run, "completed:"+run.GetID())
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
