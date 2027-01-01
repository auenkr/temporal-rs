package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const queueBatch = 24

type queueSnapshot struct {
	hints    [2]int64
	legacy   int64
	enhanced int64
	local    [2]map[string]bool
	pollers  map[string]bool
}

func readQueueSnapshot(ctx context.Context, api wf.WorkflowServiceClient, ns, name string, kind enums.TaskQueueType) (queueSnapshot, error) {
	var s queueSnapshot
	for i, partition := range []string{name, "/_sys/" + name + "/1"} {
		res, err := api.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &tq.TaskQueue{Name: partition}, TaskQueueType: kind, IncludeTaskQueueStatus: true, ReportStats: i == 0})
		if err != nil || res.GetTaskQueueStatus() == nil || i == 0 && res.GetStats() == nil {
			return s, fmt.Errorf("partition %d missing status or stats: %v %v", i, res, err)
		}
		if i == 0 {
			s.legacy = res.Stats.ApproximateBacklogCount
		}
		s.hints[i] = res.TaskQueueStatus.BacklogCountHint
		s.local[i] = map[string]bool{}
		for _, p := range res.Pollers {
			s.local[i][p.Identity] = true
		}
	}
	res, err := api.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &tq.TaskQueue{Name: name}, ApiMode: 1, ReportStats: true, ReportPollers: true})
	info := res.GetVersionsInfo()[""].GetTypesInfo()[int32(kind)]
	if err != nil || info.GetStats() == nil {
		return s, fmt.Errorf("missing enhanced stats: %v %v", res, err)
	}
	s.enhanced = info.Stats.ApproximateBacklogCount
	s.pollers = map[string]bool{}
	for _, p := range info.Pollers {
		if s.pollers[p.Identity] {
			return s, fmt.Errorf("duplicate enhanced poller %q", p.Identity)
		}
		s.pollers[p.Identity] = true
	}
	return s, nil
}

func (s queueSnapshot) matches(n int64, identities map[string]bool) bool {
	union := maps.Clone(s.local[0])
	maps.Copy(union, s.local[1])
	return s.hints[0] >= 0 && s.hints[1] >= 0 && (n != queueBatch || s.hints[0] > 0 && s.hints[1] > 0) &&
		s.hints[0]+s.hints[1] == n && s.legacy == n && s.enhanced == n && maps.Equal(union, identities) && maps.Equal(s.pollers, identities)
}

func multipartQueue(ctx context.Context, ns, owner string, goAPI, rustAPI wf.WorkflowServiceClient, c *cluster.Cluster, replacements []string) error {
	queue := smokeStartRequest(ns).TaskQueue
	if os.Getenv("EVALS_CHILD_FIRST") == "true" {
		queue.Name = "held-child-" + queue.Name
	}
	runs := map[string]string{}
	started := map[string]int64{}
	for range queueBatch {
		r := smokeStartRequest(ns)
		r.TaskQueue = queue
		r.WorkflowExecutionTimeout = durationpb.New(6 * time.Minute)
		res, err := goAPI.StartWorkflowExecution(ctx, r)
		if err != nil {
			return err
		}
		runs[r.WorkflowId] = res.RunId
	}
	apis := []wf.WorkflowServiceClient{goAPI, rustAPI}
	for phase, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY, enums.TASK_QUEUE_TYPE_WORKFLOW} {
		pending := maps.Clone(runs)
		identities := map[string]bool{}
		if phase == 2 && replacements == nil {
			identities["worker-1-0"], identities["worker-1-1"] = true, true
		}
		var tokens [][]byte
		fixed := replacements == nil && os.Getenv("EVALS_FIXED_DRAIN") == "true"
		childFirst := fixed && os.Getenv("EVALS_CHILD_FIRST") == "true"
		var order fixedQueueOrder
		cut, refresh := queueBatch/2, -1
		for i := 0; i <= queueBatch; i++ {
			if fixed && (childFirst && i == 1 || !childFirst && i > 0 && i < queueBatch && i%6 == 0) {
				if err := order.observe(ctx, ns, owner, queue.Name, apis, kind, pending, identities); err != nil {
					return fmt.Errorf("phase=%d: %w", phase, err)
				}
			} else if i == 0 || !fixed && (i == cut || i == refresh) || i == queueBatch {
				canAdvance := replacements != nil && (i == cut && cut < queueBatch/2+3 || i == refresh && refresh < cut+5)
				before, err := awaitMultipart(ctx, ns, owner, queue.Name, apis, kind, int64(len(pending)), identities, canAdvance)
				if errors.Is(err, errPendingAck) {
					if i == cut {
						cut++
					} else {
						refresh++
					}
				} else if err != nil {
					return fmt.Errorf("phase=%d: %w", phase, err)
				}
				if fixed && i == 0 {
					order, err = readFixedOrder(ctx, queue.Name, phase, runs)
					if err != nil {
						return err
					}
				}
				if replacements != nil && i == cut {
					refresh = cut + 2
					next := replacements[phase]
					if err := c.SwapMatching(ctx, next); err != nil {
						return err
					}
					for _, peer := range apis {
						if err := waitForQueuePeer(ctx, ns, peer); err != nil {
							return err
						}
					}
					clear(identities)
					after, err := awaitMultipart(ctx, ns, next, queue.Name, apis, kind, int64(len(pending)), identities, false)
					if err != nil || before != after {
						return fmt.Errorf("phase=%d %s to %s hints=%v then %v: %v", phase, owner, next, before, after, err)
					}
					fmt.Printf("Mid-drain phase=%d %s to %s retained=%v\n", phase, owner, next, after)
					owner = next
				}
			}
			if i == queueBatch {
				break
			}
			api := apis[i%2]
			identity := fmt.Sprintf("worker-%d-%d", kind, i%2)
			if refresh >= 0 {
				identity += "-fresh"
			}
			identities[identity] = true
			var ex *common.WorkflowExecution
			var token []byte
			if phase == 1 {
				t, err := api.PollActivityTaskQueue(ctx, &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: identity})
				if err != nil || t.GetActivityId() != "probe" || t.GetAttempt() != 1 {
					return fmt.Errorf("activity poll %d: %v %v", i, t.GetWorkflowExecution(), err)
				}
				ex, token = t.WorkflowExecution, t.TaskToken
			} else {
				t, err := api.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: identity})
				if err != nil || t.GetAttempt() != 1 {
					return fmt.Errorf("workflow poll %d: %v %v", i, t.GetWorkflowExecution(), err)
				}
				id := t.GetWorkflowExecution().GetWorkflowId()
				if t.GetStartedEventId() <= started[id] {
					return fmt.Errorf("workflow %s repeated start event %d", id, t.GetStartedEventId())
				}
				started[id] = t.GetStartedEventId()
				ex, token = t.WorkflowExecution, t.TaskToken
			}
			if len(token) == 0 || ex.GetRunId() == "" || pending[ex.GetWorkflowId()] != ex.GetRunId() {
				return fmt.Errorf("unexpected or repeated delivery %v", ex)
			}
			delete(pending, ex.WorkflowId)
			if phase == 1 {
				tokens = append(tokens, token)
				continue
			}
			command := &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}
			if phase == 0 {
				a := &cmd.ScheduleActivityTaskCommandAttributes{ActivityId: "probe", ActivityType: &common.ActivityType{Name: "probe"}, TaskQueue: queue, StartToCloseTimeout: durationpb.New(3 * time.Minute)}
				command = &cmd.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK, Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: a}}
			}
			if _, err := api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: token, Commands: []*cmd.Command{command}}); err != nil {
				return err
			}
		}
		// Hold activity completions until the entire activity backlog has drained.
		for _, token := range tokens {
			if _, err := goAPI.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: token}); err != nil {
				return err
			}
		}
	}
	for id, run := range runs {
		ex := &common.WorkflowExecution{WorkflowId: id, RunId: run}
		if err := verifyDrainedHistory(ctx, ns, ex, apis); err != nil {
			return fmt.Errorf("final history %s: %w", run, err)
		}
	}
	fmt.Printf("Drained histories runs=%d frontends=%d\n", len(runs), len(apis))
	return nil
}

// FIFO acknowledgement only advances through a contiguous prefix. A paused
// queue can need another delivery before its estimate catches up.
var errPendingAck = errors.New("partial backlog still above pending count")

func awaitMultipart(ctx context.Context, ns, owner, name string, apis []wf.WorkflowServiceClient, kind enums.TaskQueueType, n int64, identities map[string]bool, canAdvance bool) ([2]int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	start := time.Now()
	for {
		var views [2]queueSnapshot
		for i, api := range apis {
			s, err := readQueueSnapshot(ctx, api, ns, name, kind)
			if err != nil {
				return [2]int64{}, err
			}
			views[i] = s
		}
		a, b := views[0], views[1]
		if canAdvance && time.Since(start) >= 6*time.Second && a.legacy > n && a.legacy < queueBatch &&
			a.matches(a.legacy, identities) && b.matches(a.legacy, identities) && a.hints == b.hints {
			fmt.Printf("Partial backlog awaiting acknowledgement pending=%d hints=%v\n", n, a.hints)
			return a.hints, errPendingAck
		}
		if a.matches(n, identities) && b.matches(n, identities) && a.hints == b.hints && maps.Equal(a.local[0], b.local[0]) && maps.Equal(a.local[1], b.local[1]) {
			fmt.Printf("Multipart matching=%s type=%d expected=%d go=%+v rust=%+v\n", owner, kind, n, a, b)
			return a.hints, nil
		}
		select {
		case <-ctx.Done():
			return a.hints, fmt.Errorf("type=%d expected=%d identities=%v go=%+v rust=%+v", kind, n, identities, a, b)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func verifyDrainedHistory(ctx context.Context, ns string, ex *common.WorkflowExecution, apis []wf.WorkflowServiceClient) error {
	want := []enums.EventType{
		enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
		enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
		enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
		enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
	}
	var first *wf.GetWorkflowExecutionHistoryResponse
	for peer, api := range apis {
		res, err := api.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: ex})
		if err != nil {
			return err
		}
		events := res.GetHistory().GetEvents()
		if len(events) != len(want) || len(res.NextPageToken) != 0 {
			return fmt.Errorf("peer %d expected one page of %d events, got %d", peer, len(want), len(events))
		}
		for i, event := range events {
			if event.GetEventId() != int64(i+1) || event.GetEventType() != want[i] {
				return fmt.Errorf("peer %d unexpected event at %d: %v", peer, i, event)
			}
		}
		for _, i := range []int{2, 8} {
			started := events[i].GetWorkflowTaskStartedEventAttributes()
			done := events[i+1].GetWorkflowTaskCompletedEventAttributes()
			if started.GetScheduledEventId() != int64(i) || done.GetScheduledEventId() != int64(i) || done.GetStartedEventId() != int64(i+1) {
				return fmt.Errorf("peer %d broken workflow task links at %d", peer, i+1)
			}
		}
		scheduled := events[4].GetActivityTaskScheduledEventAttributes()
		started := events[5].GetActivityTaskStartedEventAttributes()
		done := events[6].GetActivityTaskCompletedEventAttributes()
		if scheduled.GetActivityId() != "probe" || scheduled.GetWorkflowTaskCompletedEventId() != 4 ||
			started.GetScheduledEventId() != 5 || started.GetAttempt() != 1 || done.GetScheduledEventId() != 5 || done.GetStartedEventId() != 6 ||
			events[10].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 10 {
			return fmt.Errorf("peer %d broken activity or close event links", peer)
		}
		if first != nil && !proto.Equal(first.History, res.History) {
			return fmt.Errorf("Frontend histories differ")
		}
		first = res
	}
	return nil
}
