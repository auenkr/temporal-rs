package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	matching "go.temporal.io/server/api/matchingservice/v1"
	queuepb "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/protobuf/proto"
)

const (
	batchPollers = 4
	batchTasks   = 6 * batchPollers
)

type reconnectBatch struct {
	*reconnectProbe
	runs    []client.WorkflowRun
	rows    string
	cleanup *cleanupProbe
	fair    *fairCleanup
}

func (p *reconnectProbe) queueBatch(ctx context.Context) (*reconnectBatch, error) {
	b := &reconnectBatch{reconnectProbe: p}
	if os.Getenv("MATCHING_FAIR_CLEANUP") == "true" {
		b.fair = &fairCleanup{keys: make(map[string]string), levels: make(map[string]cleanupLevel)}
		b.fair.weighted = os.Getenv("MATCHING_WEIGHTED_CLEANUP") == "true"
		b.fair.restore = os.Getenv("MATCHING_COUNTER_RESTORE") == "true"
		if os.Getenv("MATCHING_COUNTER_EVICTION") == "true" {
			b.fair.eviction = &counterEviction{load: os.Getenv("MATCHING_SKETCH_LOAD") == "true"}
			b.fair.eviction.cold = os.Getenv("MATCHING_COLD_KEYS") == "true"
			if os.Getenv("MATCHING_COLD_STREAM") == "true" {
				b.fair.eviction.overload = os.Getenv("MATCHING_COLD_OVERLOAD") == "true"
				if os.Getenv("MATCHING_LATE_OVERLOAD") == "true" {
					b.fair.eviction.late = &lateOverload{}
				}
				b.fair.eviction.victim = "tie-000"
				if os.Getenv("MATCHING_RECONNECT_TRIAL") == "2" {
					b.fair.eviction.victim = "tie-036"
				}
			}
		}
	}
	if err := b.appendRuns(ctx, b.initialCount()); err != nil {
		return nil, err
	}
	seen := make(map[string]string)
	bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for {
		rows, err := matchingRowsForLayout(bounded, p.ns, p.queue, b.runs, seen, true)
		if err == nil {
			b.rows = rows
			if os.Getenv("MATCHING_RECONNECT_CLEANUP") == "true" {
				b.cleanup = &cleanupProbe{known: seen}
				if b.fair != nil {
					pending := make(map[string]client.WorkflowRun)
					for _, run := range b.runs {
						pending[run.GetID()] = run
					}
					if _, _, err := b.fairSnapshot(ctx, pending); err != nil {
						return nil, err
					}
				}
				if err := b.checkAck(ctx, "preload", 0, 1); err != nil {
					return nil, err
				}
			}
			return b, nil
		}
		if !errors.Is(err, errPendingDispatch) {
			return nil, err
		}
		select {
		case <-bounded.Done():
			return nil, fmt.Errorf("preload: %w", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (b *reconnectBatch) appendRuns(ctx context.Context, count int) error {
	for range count {
		id := uuid.NewString()
		if b.fair != nil {
			if b.fair.restore && len(b.runs) == b.initialCount()-1 {
				// The writer samples top keys after a write, once the normal
				// one-minute timer (10% jitter) has fired. Leave one write.
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(68 * time.Second):
				}
			}
			if err := b.startFair(ctx, id); err != nil {
				return err
			}
			continue
		}
		run, err := b.env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: id, TaskQueue: b.queue, WorkflowTaskTimeout: lostTaskTimeout, WorkflowExecutionTimeout: 5 * time.Minute,
		}, completeWorkflow, id)
		if err != nil {
			return err
		}
		b.runs = append(b.runs, run)
	}
	return nil
}

func (b *reconnectBatch) poll(ctx context.Context, svc matching.MatchingServiceClient, queue, identity string) (*matching.PollWorkflowTaskQueueResponse, time.Duration, error) {
	bounded, cancel := context.WithTimeout(ctx, livePollLimit+900*time.Millisecond)
	defer cancel()
	start := time.Now()
	task, err := svc.PollWorkflowTaskQueue(bounded, &matching.PollWorkflowTaskQueueRequest{
		NamespaceId: b.ns, PollerId: uuid.NewString(), PollRequest: &wf.PollWorkflowTaskQueueRequest{
			Namespace: b.env.Namespace, Identity: identity, TaskQueue: &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL},
		},
	})
	elapsed := time.Since(start)
	if err != nil || elapsed > livePollLimit || task == nil {
		return nil, elapsed, fmt.Errorf("batch poll %s after %s: %v", identity, elapsed, err)
	}
	return task, elapsed, nil
}

func (b *reconnectBatch) drain(ctx context.Context, child matching.MatchingServiceClient, pair string) error {
	if err := eventually(ctx, 30*time.Second, b.check); err != nil {
		return err
	}
	joined := time.Now()
	rows, err := matchingRowsForLayout(ctx, b.ns, b.queue, b.runs, nil, true)
	if err != nil || rows != b.rows {
		return fmt.Errorf("%s persisted root batch changed across replacement: %v", pair, err)
	}
	budget := 45 * time.Second
	if b.cleanup != nil {
		if err := b.checkAck(ctx, "rejoined", 0, 1); err != nil {
			return err
		}
		budget += 2 * cleanupPause
		if b.streaming() && b.fair.eviction.late != nil {
			budget += 2 * time.Minute // second checkpoint timer and graceful handover
		}
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	type receipt struct {
		worker string
		task   *matching.PollWorkflowTaskQueueResponse
		err    error
	}
	out := make(chan receipt, batchPollers)
	pending := make(map[string]client.WorkflowRun)
	for _, run := range b.runs {
		pending[run.GetID()] = run
	}
	var positions coldPositions
	// Reserve one slot per expected receipt. An empty OK retries the same
	// slot, so a fast worker cannot leave a slower one polling past drain.
	for wave := 0; len(pending) > 0; wave++ {
		if b.cleanup != nil && len(pending) == 1 {
			if err := waitForGCInterval(ctx); err != nil {
				return err
			}
		}
		width := min(batchPollers, len(pending))
		for i := range width {
			go func() {
				worker := fmt.Sprintf("batch-%d", i)
				for attempt := 1; ; attempt++ {
					start := time.Since(joined)
					task, elapsed, err := b.poll(ctx, child, "/_sys/"+b.queue+"/1", worker)
					if wave == 0 || attempt > 1 || proto.Size(task) == 0 {
						fmt.Printf("batch poll pair=%s trial=%s wave=%d worker=%d attempt=%d start_ms=%d elapsed_ms=%d filled=%t\n",
							pair, os.Getenv("MATCHING_RECONNECT_TRIAL"), wave, i, attempt, start.Milliseconds(), elapsed.Milliseconds(), proto.Size(task) > 0)
					}
					if err != nil || proto.Size(task) > 0 {
						out <- receipt{worker, task, err}
						return
					}
				}
			}()
		}
		for range width {
			r := <-out
			if r.err != nil {
				return r.err
			}
			task := r.task
			exec := task.GetWorkflowExecution()
			run, ok := pending[exec.GetWorkflowId()]
			if !ok || run.GetRunID() != exec.GetRunId() || task.GetAttempt() != 1 || task.GetStartedEventId() != 3 || len(task.GetTaskToken()) == 0 {
				return fmt.Errorf("%s unexpected or duplicate receipt %v attempt=%d start=%d", pair, exec, task.GetAttempt(), task.GetStartedEventId())
			}
			delete(pending, run.GetID())
			if b.fair != nil && b.fair.eviction != nil && b.fair.eviction.cold {
				positions.record(b, run.GetID(), len(pending))
			}
			_, err := b.env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
				Namespace: b.env.Namespace, TaskToken: task.TaskToken, Identity: r.worker,
				Commands: []*command.Command{{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}},
				}},
			})
			if err != nil {
				return err
			}
		}
		if b.cleanup != nil {
			if err := b.afterWave(ctx, wave, pending); err != nil {
				return err
			}
		}
	}
	want := b.initialCount()
	if b.cleanup != nil {
		want += b.refillCount()
		if b.streaming() {
			want += streamWaves * b.hotPerWave()
			if b.fair.eviction.late != nil {
				want += 2 + b.liveCount()
			}
		}
	}
	if len(b.runs) != want {
		return fmt.Errorf("unexpected batch size %d", len(b.runs))
	}
	if b.fair != nil && b.fair.eviction != nil && b.fair.eviction.cold {
		if err := positions.compare(pair, want-probeEnd-b.liveCount()); err != nil {
			return err
		}
	}
	fmt.Printf("batch drain pair=%s trial=%s receipts=%d since_join_ms=%d\n", pair, os.Getenv("MATCHING_RECONNECT_TRIAL"), len(b.runs), time.Since(joined).Milliseconds())
	return nil
}

func (b *reconnectBatch) verifyRestart(ctx context.Context, root matching.MatchingServiceClient, pair string) error {
	if err := eventually(ctx, 30*time.Second, b.check); err != nil {
		return err
	}
	// A child timeout can mask a broken forwarding connection. Poll the
	// restarted root directly and require its local readers to report drain.
	task, elapsed, err := b.poll(ctx, root, b.queue, "batch-restart")
	if err != nil || proto.Size(task) != 0 {
		return fmt.Errorf("%s expected empty restart poll, got %v: %v", pair, task.GetWorkflowExecution(), err)
	}
	res, err := root.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
		NamespaceId: b.ns, OnlyIfLoaded: true, ReportStats: true, ReportInternalTaskQueueStatus: true,
		Versions: &tq.TaskQueueVersionSelection{Unversioned: true},
		TaskQueuePartition: &queuepb.TaskQueuePartition{TaskQueue: b.queue, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId: &queuepb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 0}},
	})
	if err != nil {
		return err
	}
	info := res.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo()
	stats := info.GetTaskQueueStats()
	if stats == nil || stats.ApproximateBacklogCount != 0 || len(info.GetInternalTaskQueueStatus()) == 0 {
		return fmt.Errorf("%s missing or nonempty restart stats %v", pair, info)
	}
	for _, q := range info.GetInternalTaskQueueStatus() {
		if !q.GetBacklogDrained() {
			return fmt.Errorf("%s restart reader still busy %v", pair, q)
		}
	}
	for _, run := range b.runs {
		for _, event := range []enums.EventType{enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED} {
			if err := b.env.wantEvents(ctx, run, event, 1); err != nil {
				return fmt.Errorf("%s workflow %s: %w", pair, run.GetID(), err)
			}
		}
	}
	if b.cleanup != nil {
		if err := b.checkFinalSQL(ctx, "restarted"); err != nil {
			return err
		}
	}
	fmt.Printf("batch restart pair=%s trial=%s empty_ms=%d backlog=0 histories=%d\n", pair, os.Getenv("MATCHING_RECONNECT_TRIAL"), elapsed.Milliseconds(), len(b.runs))
	return nil
}
