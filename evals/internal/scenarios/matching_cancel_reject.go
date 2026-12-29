package scenarios

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

func (p pollProbe) accessTime(ctx context.Context, identity string) (time.Time, error) {
	resp, err := p.service.DescribeTaskQueue(ctx, &matching.DescribeTaskQueueRequest{
		NamespaceId: p.ns, DescRequest: &wf.DescribeTaskQueueRequest{Namespace: p.namespace, TaskQueue: p.queue, TaskQueueType: p.kind},
	})
	if err != nil {
		return time.Time{}, err
	}
	for _, worker := range resp.GetDescResponse().GetPollers() {
		if worker.Identity == identity && worker.LastAccessTime.IsValid() {
			return worker.LastAccessTime.AsTime(), nil
		}
	}
	return time.Time{}, fmt.Errorf("missing poller %s", identity)
}

func (e *Env) cancelRejectedStart(ctx context.Context, root, child pollProbe, run client.WorkflowRun, dir, worker, poller string, scheduled int, first <-chan error, wait func(string) error) error {
	direct := child.queue.Name == root.queue.Name
	cancelID := func() error {
		_, err := root.service.CancelOutstandingPoll(ctx, &matching.CancelOutstandingPollRequest{
			NamespaceId: root.ns, TaskQueue: root.queue, TaskQueueType: root.kind, PollerId: poller,
		})
		return err
	}
	// During RecordTaskStarted there is no cancellable poll on the root.
	if direct {
		if err := cancelID(); err != nil {
			return err
		}
	}
	if err := e.Client.TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "reject held start"); err != nil {
		return err
	}
	before, err := root.accessTime(ctx, worker)
	if err != nil {
		return err
	}
	if err := os.WriteFile(dir+"/release", nil, 0600); err != nil {
		return err
	}
	if err := wait("rejected"); err != nil {
		return err
	}
	// The matched poll updated history before the barrier. Only a later
	// timestamp proves the same client RPC has entered the next poll wait.
	var after time.Time
	if err := eventually(ctx, 5*time.Second, func() error {
		t, err := root.accessTime(ctx, worker)
		if err != nil {
			return err
		}
		if !t.After(before) {
			return fmt.Errorf("poller %s did not re-register after %v", worker, before)
		}
		after = t
		return nil
	}); err != nil {
		return err
	}
	select {
	case err := <-first:
		return fmt.Errorf("original poll ended before cancellation: %v", err)
	default:
	}
	mode := "forwarded-worker"
	if direct {
		mode = "direct-id"
		if err := cancelID(); err != nil {
			return err
		}
	} else if err := root.shutdown(ctx, worker, 2); err != nil {
		return err
	}
	if err := awaitEmptyPoll(first); err != nil {
		return err
	}
	if direct {
		if err := cancelID(); err != nil {
			return err
		}
		if err := root.history(ctx, worker, true); err != nil {
			return err
		}
	} else if err := child.history(ctx, worker, false); err != nil {
		return err
	}
	if err := root.shutdown(ctx, worker, 0); err != nil {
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
	want := enum.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED
	if scheduled == 5 {
		want = enum.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED
	}
	if len(events) != scheduled+1 || events[scheduled-1].EventType != want ||
		events[scheduled].GetWorkflowExecutionTerminatedEventAttributes().GetReason() != "reject held start" {
		return fmt.Errorf("unexpected closed history %s", raw)
	}
	fmt.Printf("rejected %s %s run=%s worker=%s poller=%s access=%d->%d NotFound canceled replay=0 events=%d\n",
		root.kind, mode, run.GetRunID(), worker, poller, before.UnixNano(), after.UnixNano(), len(events))
	return nil
}
