package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const reassignmentWindow = 4 * time.Second

type reassignment struct {
	sdk         client.Client
	execution   *common.WorkflowExecution
	normal, old *tq.TaskQueue
	current     *tq.TaskQueue
	binding     stickyBinding
	mode        string
}

func gatewayReassign(ctx context.Context, sdk client.Client, takeover func() error) error {
	var cases []*reassignment
	for _, mode := range []string{"same", "different"} {
		id := "reassign-" + uuid.NewString()
		normal := &tq.TaskQueue{Name: id, Kind: enums.TASK_QUEUE_KIND_NORMAL}
		old := &tq.TaskQueue{Name: id + "-a", NormalName: id, Kind: enums.TASK_QUEUE_KIND_STICKY}
		current := old
		if mode == "different" {
			current = &tq.TaskQueue{Name: id + "-b", NormalName: id, Kind: enums.TASK_QUEUE_KIND_STICKY}
		}
		run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowExecutionTimeout: 2 * time.Minute}, "ReassignProbe")
		if err != nil {
			return err
		}
		r := &reassignment{sdk, &common.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}, normal, old, current, stickyBinding{}, mode}
		if err := r.race(ctx); err != nil {
			return fmt.Errorf("%s reassignment: %w", mode, err)
		}
		cases = append(cases, r)
	}
	if err := takeover(); err != nil {
		return err
	}
	for _, r := range cases {
		if err := r.route(ctx, "reloaded", r.current); err != nil {
			return err
		}
		if err := sdk.TerminateWorkflow(ctx, r.normal.Name, r.execution.RunId, "reassignment verified"); err != nil {
			return err
		}
	}
	return nil
}

func (r *reassignment) poll(ctx context.Context, queue *tq.TaskQueue) (*wf.PollWorkflowTaskQueueResponse, error) {
	task, err := r.sdk.WorkflowService().PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{
		Namespace: gatewayHistoryNamespace, TaskQueue: queue, Identity: "reassign-probe",
	})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), r.execution) || len(task.GetTaskToken()) == 0 {
		return nil, fmt.Errorf("invalid poll on %s (%v)", queue.Name, err)
	}
	return task, nil
}

func (r *reassignment) bind(ctx context.Context, queue, target *tq.TaskQueue) error {
	task, err := r.poll(ctx, queue)
	if err != nil {
		return err
	}
	if task.Query != nil || task.StartedEventId <= r.binding.started {
		return fmt.Errorf("expected newer workflow task on %s", queue.Name)
	}
	_, err = r.sdk.WorkflowService().RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
		Namespace: gatewayHistoryNamespace, Identity: "reassign-probe", TaskToken: task.TaskToken,
		StickyAttributes: &tq.StickyExecutionAttributes{WorkerTaskQueue: target, ScheduleToStartTimeout: durationpb.New(reassignmentWindow)},
	})
	if err != nil {
		return err
	}
	r.binding = stickyBinding{target.Name, reassignmentWindow, task.StartedEventId}
	return checkStickyRow(ctx, r.execution.RunId, r.mode+"-bound", r.binding)
}

func (r *reassignment) race(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := r.bind(ctx, r.normal, r.old); err != nil {
		return err
	}
	type heldQuery struct {
		task *wf.PollWorkflowTaskQueueResponse
		at   time.Time
		err  error
	}
	held := make(chan heldQuery, 1)
	go func() {
		task, err := r.poll(ctx, r.old)
		held <- heldQuery{task, time.Now(), err}
	}()
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	code, body, err := queryThroughGateway(ctx, r.normal.Name, r.execution.RunId, "750m")
	elapsed := time.Since(start)
	var compact bytes.Buffer
	if err != nil || code != 504 || json.Compact(&compact, body) != nil || compact.String() != `{"code":4,"message":"query timed out before a worker could process it"}` {
		return fmt.Errorf("held query HTTP %d %s (%v)", code, body, err)
	}
	q := <-held
	if q.err != nil || q.task.GetQuery().GetQueryType() != "state" || q.at.Before(start) || q.at.Sub(start) >= 750*time.Millisecond || q.at.Sub(start) >= elapsed {
		return fmt.Errorf("old sticky query was not delivered before expiry (%v)", q.err)
	}
	if err := r.sdk.SignalWorkflow(ctx, r.normal.Name, r.execution.RunId, "rebind", r.mode); err != nil {
		return err
	}
	if err := r.bind(ctx, r.old, r.current); err != nil {
		return err
	}
	bound := time.Since(start)
	if err := r.route(ctx, "during", r.current); err != nil {
		return err
	}
	verified := time.Since(start)
	if verified >= reassignmentWindow {
		return fmt.Errorf("missed outstanding dispatch window: %v", verified)
	}
	time.Sleep(time.Until(q.at.Add(reassignmentWindow + 500*time.Millisecond)))
	payload, err := converter.GetDefaultDataConverter().ToPayloads("obsolete")
	if err != nil {
		return err
	}
	_, err = r.sdk.WorkflowService().RespondQueryTaskCompleted(ctx, &wf.RespondQueryTaskCompletedRequest{
		Namespace: gatewayHistoryNamespace, TaskToken: q.task.TaskToken, CompletedType: enums.QUERY_RESULT_TYPE_ANSWERED, QueryResult: payload,
	})
	if !expiredQueryTask(err) {
		return fmt.Errorf("obsolete answer: %v", err)
	}
	fmt.Printf("gateway-race mode=%s held-ms=%d HTTP=504 elapsed-ms=%d bound-ms=%d verified-ms=%d late=NotFound\n", r.mode, q.at.Sub(start).Milliseconds(), elapsed.Milliseconds(), bound.Milliseconds(), verified.Milliseconds())
	want := r.current
	// Pinned Go clears the cached queue unconditionally on the old timeout.
	if os.Getenv("HISTORY_IMPL") == "go" {
		want = r.normal
	}
	return r.route(ctx, "after", want)
}

func (r *reassignment) route(ctx context.Context, phase string, want *tq.TaskQueue) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	type delivery struct {
		queue *tq.TaskQueue
		task  *wf.PollWorkflowTaskQueueResponse
		err   error
	}
	polls := make(chan delivery, 3)
	queues := []*tq.TaskQueue{r.normal, r.current}
	if r.old != r.current {
		queues = append(queues, r.old)
	}
	for _, queue := range queues {
		go func() {
			task, err := r.poll(ctx, queue)
			polls <- delivery{queue, task, err}
		}()
	}
	time.Sleep(300 * time.Millisecond)
	done := make(chan error, 1)
	go func() {
		value, err := r.sdk.QueryWorkflow(ctx, r.normal.Name, r.execution.RunId, "state")
		if err == nil {
			var got string
			if err = value.Get(&got); err == nil && got != phase {
				err = fmt.Errorf("wrong query answer %q", got)
			}
		}
		done <- err
	}()
	select {
	case d := <-polls:
		if d.err != nil || d.task.GetQuery().GetQueryType() != "state" {
			return fmt.Errorf("unexpected %s delivery (%v)", phase, d.err)
		}
		fmt.Printf("gateway-reassign mode=%s phase=%s run=%s queue=%s expected=%s started=%d\n", r.mode, phase, r.execution.RunId, d.queue.Name, want.Name, r.binding.started)
		if d.queue != want {
			return fmt.Errorf("unexpected %s query route", phase)
		}
		payload, err := converter.GetDefaultDataConverter().ToPayloads(phase)
		if err != nil {
			return err
		}
		_, err = r.sdk.WorkflowService().RespondQueryTaskCompleted(ctx, &wf.RespondQueryTaskCompletedRequest{
			Namespace: gatewayHistoryNamespace, TaskToken: d.task.TaskToken, CompletedType: enums.QUERY_RESULT_TYPE_ANSWERED, QueryResult: payload,
		})
		if err != nil {
			return err
		}
	case err := <-done:
		return fmt.Errorf("%s query ended before delivery (%v)", phase, err)
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := <-done; err != nil {
		return err
	}
	return checkStickyRow(ctx, r.execution.RunId, r.mode+"-"+phase, r.binding)
}
