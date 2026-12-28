package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

// MixedSwap keeps the original three deliveries across two listener proof windows.
type MixedSwap struct {
	env      *Env
	workflow pausedWorkflow
	tasks    []*ws.PollActivityTaskQueueResponse
	stored   string
	before   *historypb.History
	done     []int
}

func (b *MixedSwap) Close() {
	if b.env != nil {
		b.env.Close()
	}
}

const mixedPending = `SELECT encode(data,'hex') FROM activity_info_maps WHERE workflow_id=:'wid' ORDER BY schedule_id;`

func (b *MixedSwap) Scenarios(selector string) []Scenario {
	switch selector {
	case "history_eager_mixed_partial":
		b.done = []int{0}
	case "history_eager_matching_first":
		b.done = []int{1}
	case "history_eager_both_inline":
		b.done = []int{0, 2}
	}
	partial := len(b.done) > 0
	return []Scenario{
		{Name: "mixed-deliver", Once: true, Run: func(ctx context.Context, env *Env) error {
			e, err := setupNamespace(ctx, env.Cluster, "eager-mixed", false)
			if err != nil {
				return err
			}
			b.env = e
			if err := b.deliver(ctx); err != nil || !partial {
				return err
			}
			return b.commitBeforeCrash(ctx)
		}},
		{Name: "mixed-complete", Once: true, Run: func(ctx context.Context, _ *Env) error {
			w := b.workflow
			if partial {
				var replay []*ws.PollActivityTaskQueueResponse
				for _, i := range b.done {
					replay = append(replay, b.tasks[i])
				}
				if err := b.rejectDuplicates(ctx, replay); err != nil {
					return err
				}
				events, err := w.history(ctx, w.runID)
				if err != nil || !proto.Equal(b.before, &historypb.History{Events: events}) {
					return fmt.Errorf("changed history after recovery and committed replay: %v", err)
				}
			}
			desc, err := b.env.Client.DescribeWorkflowExecution(ctx, w.id, w.runID)
			if err != nil || len(desc.GetPendingActivities()) != len(b.pendingIndexes()) {
				return fmt.Errorf("recovered pending count=%d: %v", len(desc.GetPendingActivities()), err)
			}
			want := map[string]bool{}
			for _, i := range b.pendingIndexes() {
				want[b.tasks[i].ActivityId] = true
			}
			for _, ai := range desc.PendingActivities {
				if !want[ai.ActivityId] || ai.Attempt != 1 || ai.State != enums.PENDING_ACTIVITY_STATE_STARTED {
					return fmt.Errorf("unexpected recovered activity %q attempt %d state %v", ai.ActivityId, ai.Attempt, ai.State)
				}
				delete(want, ai.ActivityId)
			}
			if rows, err := chainSQL(ctx, w.id, mixedPending); err != nil || rows != b.stored {
				return fmt.Errorf("recovery changed activity rows: %v", err)
			}
			if err := b.finish(ctx, true); err != nil {
				return err
			}
			if rows, err := chainSQL(ctx, w.id, mixedPending); err != nil || rows != "" {
				return fmt.Errorf("pending activities after closure: %v", err)
			}
			return nil
		}},
	}
}

// Replace runs between the two captures, with History down during the SQL read.
func (b *MixedSwap) Replace(ctx context.Context, target string) error {
	if len(b.tasks) != 3 {
		return errors.New("missing mixed deliveries")
	}
	if err := b.env.Cluster.CrashService("history"); err != nil {
		return err
	}
	stored, err := chainSQL(ctx, b.workflow.id, mixedPending)
	rows := strings.Fields(stored)
	if err != nil || len(rows) != len(b.pendingIndexes()) {
		return fmt.Errorf("stopped owner pending count=%d: %v", len(rows), err)
	}
	for index, i := range b.pendingIndexes() {
		row := rows[index]
		data, err := hex.DecodeString(row)
		if err != nil {
			return err
		}
		var ai persistence.ActivityInfo
		var token tokenpb.Task
		if err := proto.Unmarshal(data, &ai); err != nil {
			return err
		}
		if err := proto.Unmarshal(b.tasks[i].TaskToken, &token); err != nil {
			return err
		}
		if token.RunId != b.workflow.runID || token.WorkflowId != b.workflow.id || token.ActivityId != b.tasks[i].ActivityId || token.ScheduledEventId != int64(5+i) || token.Attempt != 1 || token.Clock == nil ||
			ai.ActivityId != token.ActivityId || ai.ScheduledEventId != token.ScheduledEventId || ai.Attempt != 1 || ai.StartedEventId == 0 || ai.StartedTime == nil || !proto.Equal(ai.StartedClock, token.Clock) {
			return fmt.Errorf("pending activity does not match original delivery %d", i)
		}
	}
	b.stored = stored
	return b.env.Cluster.StartStoppedHistory(ctx, target)
}

func (b *MixedSwap) rejectDuplicates(ctx context.Context, tasks []*ws.PollActivityTaskQueueResponse) error {
	const duplicate = "invalid activityID or activity already timed out or invoking workflow is completed"
	for _, task := range tasks {
		err := b.complete(ctx, task)
		var missing *serviceerror.NotFound
		if !errors.As(err, &missing) || serviceerror.ToStatus(missing).Code() != codes.NotFound || missing.Error() != duplicate {
			return fmt.Errorf("duplicate %s: %T %v", task.ActivityId, err, err)
		}
	}
	return nil
}

func (b *MixedSwap) pendingIndexes() []int {
	var pending []int
	for i := range b.tasks {
		if !slices.Contains(b.done, i) {
			pending = append(pending, i)
		}
	}
	return pending
}

func (b *MixedSwap) complete(ctx context.Context, task *ws.PollActivityTaskQueueResponse) error {
	_, err := b.env.Client.WorkflowService().RespondActivityTaskCompleted(ctx, &ws.RespondActivityTaskCompletedRequest{
		Namespace: b.env.Namespace, TaskToken: task.TaskToken, Identity: "mixed",
	})
	return err
}

func (b *MixedSwap) commitBeforeCrash(ctx context.Context) error {
	for _, i := range b.done {
		if err := b.complete(ctx, b.tasks[i]); err != nil {
			return err
		}
	}
	events, err := b.workflow.history(ctx, b.workflow.runID)
	if err != nil {
		return err
	}
	starts := map[int64]int64{}
	completed := 0
	for _, event := range events {
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
			id := a.ScheduledEventId
			if id < 5 || id > 7 || starts[id] != 0 || a.Attempt != 1 {
				return fmt.Errorf("unexpected pre-crash activity start for %d", id)
			}
			starts[id] = event.EventId
		}
		if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
			id := a.ScheduledEventId
			if completed >= len(b.done) || id != int64(5+b.done[completed]) || starts[id] == 0 || a.StartedEventId != starts[id] {
				return fmt.Errorf("unexpected pre-crash activity completion for %d", id)
			}
			completed++
		}
	}
	if completed != len(b.done) {
		return fmt.Errorf("pre-crash completions: got %d want %d", completed, len(b.done))
	}
	b.before = &historypb.History{Events: events}
	return nil
}
