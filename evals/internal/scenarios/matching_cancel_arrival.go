package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func checkTransientStarts(dir, witness string) error {
	var ids [3]string
	for i := range ids {
		raw, err := os.ReadFile(fmt.Sprintf("%s/start-%d", dir, i))
		if err != nil {
			return err
		}
		id, ok := strings.CutPrefix(string(raw), witness+" ")
		if !ok || uuid.Validate(id) != nil {
			return fmt.Errorf("wrong transient start %d: %s", i, raw)
		}
		ids[i] = id
	}
	fmt.Printf("transient starts %s request IDs %v\n", witness, ids)
	if ids[0] != ids[1] || ids[1] == ids[2] {
		return fmt.Errorf("expected one transport retry then a new Matching start: %v", ids)
	}
	return nil
}

func (e *Env) cancelArrival(ctx context.Context, root, child pollProbe) error {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("/tmp", "arrival-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	target := filepath.Base(dir)
	if err := os.WriteFile(dir+"/armed", nil, 0600); err != nil {
		return err
	}
	poller := uuid.NewString()
	first, err := child.start(ctx, poller, target)
	if err != nil {
		return err
	}
	if child.queue.Name != root.queue.Name {
		if err := forwardedRegistration(ctx, root, target, 1); err != nil {
			return err
		}
	}
	activity := root.kind == enum.TASK_QUEUE_TYPE_ACTIVITY
	queue, scheduled := root.queue.Name, 2
	if activity {
		queue, scheduled = "driver-"+uuid.NewString(), 5
	}
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: uuid.NewString(), TaskQueue: queue, WorkflowTaskTimeout: 6 * time.Second, WorkflowExecutionTimeout: time.Minute,
	}, "cancel-arrival")
	if err != nil {
		return err
	}
	svc := e.Client.WorkflowService()
	complete := func(token []byte, identity string, command *cmd.Command) error {
		_, err := svc.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: e.Namespace, Identity: identity, TaskToken: token, Commands: []*cmd.Command{command},
		})
		return err
	}
	payload, err := converter.GetDefaultDataConverter().ToPayloads(run.GetID())
	if err != nil {
		return err
	}
	if activity {
		task, err := e.pollWorkflow(ctx, queue)
		if err != nil {
			return err
		}
		if err := e.isFirstDelivery(run, task.WorkflowExecution, task.Attempt); err != nil {
			return err
		}
		err = complete(task.TaskToken, "transfer-eval", &cmd.Command{
			CommandType: enum.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &cmd.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: &cmd.ScheduleActivityTaskCommandAttributes{
				ActivityId: "arrival", ActivityType: &common.ActivityType{Name: "arrival"}, TaskQueue: root.queue, Input: payload,
				StartToCloseTimeout: durationpb.New(6 * time.Second), ScheduleToCloseTimeout: durationpb.New(35 * time.Second),
				RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 1, MaximumAttempts: 2},
			}},
		})
		if err != nil {
			return err
		}
	}
	witness := fmt.Sprintf("%s %s %d", run.GetID(), run.GetRunID(), scheduled)
	wait := func(stage string) error {
		return eventually(ctx, 8*time.Second, func() error {
			data, err := os.ReadFile(dir + "/" + stage)
			if err != nil || string(data) != witness {
				return fmt.Errorf("%s expected %s got %s: %v", stage, witness, data, err)
			}
			return nil
		})
	}
	if err := wait("started"); err != nil {
		return err
	}
	select {
	case err := <-first:
		return fmt.Errorf("poll returned before shutdown: %v", err)
	default:
	}
	if os.Getenv("MATCHING_CANCEL_REJECT") == "true" {
		return e.cancelRejectedStart(ctx, root, child, run, dir, target, poller, scheduled, first, wait)
	}
	transient := os.Getenv("MATCHING_CANCEL_TRANSIENT") == "true"
	expectedCount, attempt := int32(1), int32(2)
	mode := "forwarded"
	if transient {
		attempt = 1
		if child.queue.Name == root.queue.Name {
			mode, expectedCount = "direct", 0
		}
		if err := checkTransientStarts(dir, witness); err != nil {
			return err
		}
	}
	// Retain a count mismatch while independently checking recovery.
	countErr := root.shutdown(ctx, target, expectedCount)
	fmt.Printf("arrival %s held=%s worker=%s shutdown=%v\n", root.kind, witness, target, countErr)
	var pollErr error
	if mode == "forwarded" {
		pollErr = awaitEmptyPoll(first)
	}
	if err := os.WriteFile(dir+"/release", nil, 0600); err != nil {
		return err
	}
	if mode == "direct" {
		pollErr = awaitEmptyPoll(first)
	}
	if err := errors.Join(pollErr, wait("released"), child.history(ctx, target, false), root.history(ctx, target, false), root.shutdown(ctx, target, 0)); err != nil {
		return errors.Join(countErr, err)
	}
	retry := uuid.NewString()
	recipient := child
	if transient {
		// Recover at the writer, independently of child forwarding capacity.
		recipient = root
	}
	var token []byte
	done := make(chan error, 1)
	go func() {
		if activity {
			t, err := recipient.service.PollActivityTaskQueue(ctx, &matching.PollActivityTaskQueueRequest{
				NamespaceId: child.ns, PollerId: uuid.NewString(), PollRequest: &wf.PollActivityTaskQueueRequest{
					Namespace: e.Namespace, TaskQueue: recipient.queue, Identity: retry, WorkerInstanceKey: retry,
				},
			})
			if err != nil || t.GetAttempt() != attempt || t.GetActivityId() != "arrival" || !proto.Equal(t.GetInput(), payload) ||
				t.GetWorkflowExecution().GetRunId() != run.GetRunID() || t.GetWorkflowExecution().GetWorkflowId() != run.GetID() || len(t.GetTaskToken()) == 0 {
				done <- fmt.Errorf("activity retry %v: %v", t, err)
				return
			}
			_, err = svc.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: e.Namespace, TaskToken: t.TaskToken, Result: payload, Identity: retry})
			done <- err
			return
		}
		t, err := recipient.service.PollWorkflowTaskQueue(ctx, &matching.PollWorkflowTaskQueueRequest{
			NamespaceId: child.ns, PollerId: uuid.NewString(), PollRequest: &wf.PollWorkflowTaskQueueRequest{
				Namespace: e.Namespace, TaskQueue: recipient.queue, Identity: retry, WorkerInstanceKey: retry,
			},
		})
		if err != nil || t.GetAttempt() != attempt || t.GetWorkflowExecution().GetRunId() != run.GetRunID() ||
			t.GetWorkflowExecution().GetWorkflowId() != run.GetID() || len(t.GetTaskToken()) == 0 {
			done <- fmt.Errorf("workflow retry %v: %v", t, err)
			return
		}
		token = t.TaskToken
		done <- nil
	}()
	if !transient {
		if err := forwardedRegistration(ctx, root, retry, 2); err != nil {
			return errors.Join(countErr, err)
		}
	}
	if err := <-done; err != nil {
		return errors.Join(countErr, err)
	}
	identity := retry
	if activity {
		identity = "transfer-eval"
		task, err := e.pollWorkflow(ctx, queue)
		if err != nil {
			return err
		}
		if err := e.isFirstDelivery(run, task.WorkflowExecution, task.Attempt); err != nil {
			return err
		}
		token = task.TaskToken
	}
	if err := complete(token, identity, &cmd.Command{
		CommandType: enum.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes:  &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{Result: payload}},
	}); err != nil {
		return err
	}
	if err := wantResult(ctx, run, run.GetID()); err != nil {
		return err
	}
	events, err := (resetWorkflow{env: e, id: run.GetID()}).history(ctx, run.GetRunID())
	if err != nil {
		return err
	}
	raw, err := protojson.Marshal(&history.History{Events: events})
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(os.Getenv("RESULTS"), run.GetRunID()+".json"), raw, 0600); err != nil {
		return err
	}
	if activity {
		if len(events) != 11 || events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != attempt ||
			events[5].GetActivityTaskStartedEventAttributes().GetIdentity() != retry || events[6].GetActivityTaskCompletedEventAttributes().GetStartedEventId() != 6 {
			return fmt.Errorf("unexpected activity history %s", raw)
		}
	} else if transient {
		if len(events) != 5 || events[2].GetWorkflowTaskStartedEventAttributes().GetIdentity() != retry ||
			events[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 || events[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 {
			return fmt.Errorf("unexpected first workflow delivery %s", raw)
		}
	} else if len(events) != 8 || events[2].GetWorkflowTaskStartedEventAttributes().GetIdentity() != target ||
		events[3].GetWorkflowTaskTimedOutEventAttributes().GetStartedEventId() != 3 || events[4].GetWorkflowTaskScheduledEventAttributes().GetAttempt() != 2 ||
		events[5].GetWorkflowTaskStartedEventAttributes().GetIdentity() != retry || events[6].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 6 {
		return fmt.Errorf("unexpected workflow history %s", raw)
	}
	if events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("missing completion %s", raw)
	}
	if transient {
		if _, err := os.Stat(dir + "/start-3"); !os.IsNotExist(err) {
			return fmt.Errorf("unexpected additional History call from canceled worker: %v", err)
		}
		fmt.Printf("transient %s %s recovered=%s retry=%s attempt=1 events=%d\n", root.kind, mode, witness, retry, len(events))
	} else {
		fmt.Printf("arrival %s recovered=%s retry=%s attempt=2 events=%d\n", root.kind, witness, retry, len(events))
	}
	return countErr
}
