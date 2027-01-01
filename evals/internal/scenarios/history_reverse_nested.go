package scenarios

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/protobuf/proto"
)

// Reset the reset run so the leaf has two ancestors with independent suffixes.
func prepareNestedReverseReset(ctx context.Context, env *Env, reverse func(string, string, int32, []byte) (*workflowservice.GetWorkflowExecutionHistoryReverseResponse, error)) (func() error, error) {
	id := uuid.NewString()
	w := resetWorkflow{env: env, id: id, queue: id}
	root, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id}, "reset")
	if err != nil {
		return nil, err
	}
	run := root.GetRunID()
	var inherited []*historypb.HistoryEvent
	for _, finish := range []int64{4, 7} {
		if err := w.completeTask(ctx, run, false); err != nil {
			return nil, err
		}
		events, err := w.history(ctx, run)
		if err != nil || int64(len(events)) != finish || events[finish-1].GetWorkflowTaskCompletedEventAttributes() == nil {
			return nil, fmt.Errorf("expected completed task at %d: %v, %v", finish, events, err)
		}
		if !proto.Equal(&historypb.History{Events: inherited}, &historypb.History{Events: events[:len(inherited)]}) {
			return nil, fmt.Errorf("reset changed ancestor prefix before %d", finish)
		}
		inherited = events[:finish-1]
		request := uuid.NewString()
		reply, err := env.Client.ResetWorkflowExecution(ctx, &workflowservice.ResetWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowExecution: w.execution(run), WorkflowTaskFinishEventId: finish,
			RequestId: request, Reason: request,
		})
		if err != nil || reply.GetRunId() == "" || reply.RunId == run || reply.RunId == root.GetRunID() {
			return nil, fmt.Errorf("reset at %d: %v, %v", finish, reply, err)
		}
		run = reply.RunId
	}
	events, err := w.history(ctx, run)
	if err != nil || len(events) != 8 || events[3].GetWorkflowTaskFailedEventAttributes() == nil || events[6].GetWorkflowTaskFailedEventAttributes() == nil ||
		!proto.Equal(&historypb.History{Events: inherited}, &historypb.History{Events: events[:6]}) {
		return nil, fmt.Errorf("expected two reset failures and inherited events 1–6: %v, %v", events, err)
	}
	slices.Reverse(events)
	page := func(runID string, token []byte, size int32, start, end int) ([]byte, error) {
		reply, err := reverse(id, runID, size, token)
		if err != nil || !proto.Equal(reply.GetHistory(), &historypb.History{Events: events[start:end]}) {
			return nil, fmt.Errorf("nested reverse offsets [%d,%d): %v, %v", start, end, reply, err)
		}
		if end == len(events) {
			if len(reply.NextPageToken) != 0 {
				return nil, fmt.Errorf("nested reverse retained terminal cursor")
			}
			return nil, nil
		}
		return reply.NextPageToken, checkLiveReverseCursor(reply.NextPageToken, run, events[0], events[end].EventId)
	}
	leaf, err := page(run, nil, 1, 0, 2)
	if err != nil {
		return nil, err
	}
	var cursor tokenspb.HistoryContinuation
	if err := proto.Unmarshal(leaf, &cursor); err != nil {
		return nil, err
	}
	var branch persistencepb.HistoryBranch
	if err := proto.Unmarshal(cursor.BranchToken, &branch); err != nil {
		return nil, err
	}
	a := branch.Ancestors
	if branch.TreeId != root.GetRunID() || len(a) != 2 || a[0].BeginNodeId != 1 || a[0].EndNodeId != 4 ||
		a[1].BeginNodeId != 4 || a[1].EndNodeId != 7 || a[0].BranchId == a[1].BranchId ||
		branch.BranchId == a[0].BranchId || branch.BranchId == a[1].BranchId {
		return nil, fmt.Errorf("expected three distinct ranges: %v", &branch)
	}
	// With limit three the leaf falls short, so Go consumes the whole middle range.
	middle, err := page("", nil, 3, 0, 5)
	if err != nil {
		return nil, err
	}
	return func() error {
		token := leaf
		for _, span := range [][2]int{{2, 3}, {3, 5}, {5, 6}, {6, 8}} {
			token, err = page("", token, 1, span[0], span[1])
			if err != nil {
				return err
			}
		}
		if _, err := page("", middle, 100, 5, 8); err != nil {
			return err
		}
		if _, err := page(run, leaf, 100, 2, 8); err != nil {
			return err
		}
		_, err = page("", nil, 100, 0, 8)
		return err
	}, nil
}
