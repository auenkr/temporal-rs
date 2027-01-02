package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	slowRuns    = 8 // every second one is held
	slowBackoff = 8 * time.Second
	slowTimeout = 6 * time.Second // start to close
)

// Matching waits one second for the start of a task that it hands straight to a
// poller. Go History gives the write two seconds at least. The first hold ends
// between the two limits and the second one after both.
var slowHolds = []time.Duration{1500 * time.Millisecond, 4 * time.Second}

// Print which process serves each listed service, after checking its executable.
func handoffOwners(c *cluster.Cluster, impls map[string]string, at time.Time) error {
	for _, service := range slices.Sorted(maps.Keys(impls)) {
		binary, pid := os.Getenv("GO_SERVER"), c.PIDs()[service]
		if impls[service] == cluster.Rust {
			binary = os.Getenv("NAMESPACE_FRONTEND")
		}
		exe := fmt.Sprintf("/proc/%d/exe", pid)
		want, err := os.Stat(binary)
		if err != nil {
			return err
		}
		got, err := os.Stat(exe)
		if err != nil || !os.SameFile(want, got) {
			return fmt.Errorf("%s pid=%d does not run %s: %v", service, pid, binary, err)
		}
		name, err := os.Readlink(exe)
		if err != nil {
			return err
		}
		fmt.Printf("Handoff owner service=%s impl=%s pid=%d exe=%s at=%s\n", service, impls[service], pid, name, at.UTC().Format(time.RFC3339Nano))
	}
	return nil
}

type slowRun struct {
	due       time.Time
	delivered []int32
	late      time.Duration // of the first delivery after the failure
	finished  bool
}

// Delay the write that records a retry's start, by holding the run's row, while
// pollers wait for that retry. No service is changed or replaced.
func slowStarts(ctx context.Context, ns string, api wf.WorkflowServiceClient, c *cluster.Cluster, history string) error {
	db, err := memberFixtureDB()
	if err != nil {
		return err
	}
	defer db.Close()
	desc, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil {
		return err
	}
	nsID := uuid.MustParse(desc.GetNamespaceInfo().GetId())
	owner, peer := os.Getenv("EVALS_FIXED_MATCHING"), api
	if os.Getenv("EVALS_SHUTDOWN_CONTROL") != "true" {
		conn, err := grpc.NewClient("passthrough:///"+signalRustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		peer = wf.NewWorkflowServiceClient(conn)
	}
	if err := handoffOwners(c, map[string]string{"frontend": cluster.Go, "matching": owner, "history": history}, time.Now()); err != nil {
		return err
	}
	for _, hold := range slowHolds {
		if err := slowStart(ctx, ns, nsID, db, api, peer, hold, owner, history); err != nil {
			return fmt.Errorf("hold=%s: %w", hold, err)
		}
	}
	return nil
}

func slowStart(ctx context.Context, ns string, nsID uuid.UUID, db *sql.DB, api, peer wf.WorkflowServiceClient, hold time.Duration, owner, history string) error {
	g := &dueGroup{}
	g.identity, g.key, g.runs = "slow-"+uuid.NewString(), uuid.NewString(), map[string]*common.WorkflowExecution{}
	g.q = &tq.TaskQueue{Name: "slow-" + g.key, Kind: enums.TASK_QUEUE_KIND_NORMAL}
	runs := map[string]*slowRun{}
	for range slowRuns {
		req := smokeStartRequest(ns)
		req.TaskQueue = g.q
		req.WorkflowExecutionTimeout, req.WorkflowTaskTimeout = durationpb.New(5*time.Minute), durationpb.New(time.Minute)
		r, err := api.StartWorkflowExecution(ctx, req)
		if err != nil {
			return err
		}
		g.runs[r.RunId] = &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: r.RunId}
		g.order, runs[r.RunId] = append(g.order, r.RunId), &slowRun{}
	}
	workflowTasks := func(c *cmd.Command) error {
		for range slowRuns {
			call, stop := context.WithTimeout(ctx, 20*time.Second)
			task, err := peer.PollWorkflowTaskQueue(call, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: g.q, Identity: g.identity})
			stop()
			if err != nil || g.runs[task.GetWorkflowExecution().GetRunId()] == nil {
				return fmt.Errorf("workflow task %v: %v", task.GetWorkflowExecution(), err)
			}
			if _, err := api.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, Identity: g.identity, TaskToken: task.TaskToken, Commands: []*cmd.Command{c}}); err != nil {
				return err
			}
		}
		return nil
	}
	c := g.schedule(runRetryPlain)
	a := c.GetScheduleActivityTaskCommandAttributes()
	a.StartToCloseTimeout = durationpb.New(slowTimeout)
	a.RetryPolicy = &common.RetryPolicy{InitialInterval: durationpb.New(slowBackoff), MaximumInterval: durationpb.New(slowBackoff), BackoffCoefficient: 1, MaximumAttempts: 5}
	if err := workflowTasks(c); err != nil {
		return err
	}
	tasks, err := g.collect(ctx, ns, peer, g.q, "", g.identity, 20*time.Second, slowRuns)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		if err := g.fail(ctx, ns, api, task.TaskToken); err != nil {
			return err
		}
	}
	for run, r := range runs {
		views, err := g.observe(ctx, ns, api, g.runs[run])
		if err != nil {
			return err
		}
		v := views[runRetryPlain]
		if v.state != enums.PENDING_ACTIVITY_STATE_SCHEDULED || v.attempt != 2 || time.Until(v.next) < 3*time.Second {
			return fmt.Errorf("run=%s is not backing off: %+v", run, v)
		}
		r.due = v.next
	}

	polling, stopPolling := context.WithCancel(ctx)
	var wait sync.WaitGroup
	var mu sync.Mutex
	var failed error
	note := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		failed = errors.Join(failed, err)
	}
	defer func() { stopPolling(); wait.Wait() }()
	for range slowRuns + 2 {
		wait.Go(func() {
			for polling.Err() == nil {
				task, err := g.take(polling, ns, peer, g.q, "", g.identity, time.Minute)
				if polling.Err() != nil {
					return
				}
				if err != nil {
					note(err)
					return
				}
				run := task.WorkflowExecution.RunId
				mu.Lock()
				r := runs[run]
				late := runTime(task.StartedTime).Sub(r.due)
				if len(r.delivered) == 0 {
					r.late = late
				}
				r.delivered = append(r.delivered, task.Attempt)
				mu.Unlock()
				if late < 0 {
					note(fmt.Errorf("run=%s attempt=%d started early by %s", run, task.Attempt, -late))
				}
				if err := g.complete(ctx, ns, api, task.TaskToken, g.identity, fmt.Sprintf("attempt %d", task.Attempt)); err != nil {
					note(fmt.Errorf("run=%s attempt=%d: %w", run, task.Attempt, err))
				}
				mu.Lock()
				r.finished = true
				mu.Unlock()
			}
		})
	}
	for i, run := range g.order {
		if i%2 == 1 {
			wait.Go(func() {
				if err := holdRun(ctx, db, nsID, g.runs[run], runs[run].due, hold); err != nil {
					note(fmt.Errorf("hold run=%s: %w", run, err))
				}
			})
		}
	}
	for until := time.Now().Add(90 * time.Second); ; {
		mu.Lock()
		open, err := 0, failed
		for _, r := range runs {
			if !r.finished {
				open++
			}
		}
		mu.Unlock()
		if err != nil {
			return err
		}
		if open == 0 {
			break
		}
		if time.Now().After(until) {
			return fmt.Errorf("%d retries never delivered", open)
		}
		if err := offlineSleep(ctx, time.Now().Add(100*time.Millisecond)); err != nil {
			return err
		}
	}
	stopPolling()
	wait.Wait()
	if failed != nil {
		return failed
	}
	if err := workflowTasks(&cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}); err != nil {
		return err
	}

	lost := [2]int{}
	latest := [2]time.Duration{}
	for i, run := range g.order {
		h, err := fullLocalHistory(ctx, api, ns, g.runs[run])
		if err != nil {
			return err
		}
		r, last, result := runs[run], int32(0), ""
		events := map[enums.EventType]int{}
		for _, e := range h.Events {
			events[e.EventType]++
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				last = a.Attempt
			}
			if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
				result = runText(a.Result)
			}
		}
		want := map[enums.EventType]int{
			enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED: 1, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED: 1,
			enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED: 2, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED: 2, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED: 2,
			enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED: 1, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED: 1, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED: 1,
		}
		if !maps.Equal(events, want) || len(r.delivered) != 1 || last != r.delivered[0] || result != fmt.Sprintf("attempt %d", last) {
			return fmt.Errorf("unexpected effects run=%s delivered=%v started=%d result=%q events=%v", run, r.delivered, last, result, events)
		}
		missed := int(last) - 2 // attempts that started without a worker
		lost[i%2] += missed
		latest[i%2] = max(latest[i%2], r.late)
		if missed > 0 {
			fmt.Printf("Handoff slow lost start hold_ms=%d run=%s delivered_attempt=%d late_ms=%d\n", hold.Milliseconds(), run, last, r.late.Milliseconds())
		}
	}
	for i, held := range []bool{false, true} {
		fmt.Printf("Handoff slow starts matching=%s history=%s hold_ms=%d held=%t runs=%d completed=%d lost=%d max_late_ms=%d\n", owner, history, hold.Milliseconds(), held, slowRuns/2, slowRuns/2, lost[i], latest[i].Milliseconds())
	}
	return nil
}

// Hold one run's row from shortly before its retry falls due. Reads still pass.
func holdRun(ctx context.Context, db *sql.DB, nsID uuid.UUID, ex *common.WorkflowExecution, due time.Time, hold time.Duration) error {
	if err := offlineSleep(ctx, due.Add(-500*time.Millisecond)); err != nil {
		return err
	}
	id := uuid.MustParse(ex.RunId)
	var shard int
	if err := db.QueryRowContext(ctx, memberSQL("SELECT shard_id FROM executions WHERE namespace_id=? AND workflow_id=? AND run_id=?"), nsID[:], ex.WorkflowId, id[:]).Scan(&shard); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var next int64
	if err := tx.QueryRowContext(ctx, memberSQL("SELECT next_event_id FROM executions WHERE shard_id=? AND namespace_id=? AND workflow_id=? AND run_id=? FOR UPDATE"), shard, nsID[:], ex.WorkflowId, id[:]).Scan(&next); err != nil {
		return err
	}
	if !time.Now().Before(due) {
		return fmt.Errorf("held only after the retry fell due")
	}
	return offlineSleep(ctx, due.Add(hold))
}
