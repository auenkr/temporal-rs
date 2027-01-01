package scenarios

import (
	"context"
	"fmt"
	"slices"

	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Save a cursor before Continue-As-New and verify it on the next History owner.
func prepareReverseContinue(ctx context.Context, env *Env, reverse func(string, string, int32, []byte) (*workflowservice.GetWorkflowExecutionHistoryReverseResponse, error)) (func() error, error) {
	run, err := env.start(ctx, closeOutcomeWorkflow)
	if err != nil {
		return nil, err
	}
	if err := env.waitForState(ctx, run, waiting); err != nil {
		return nil, err
	}
	id, original := run.GetID(), run.GetRunID()
	forward := func(runID string) ([]*historypb.HistoryEvent, error) {
		reply, err := env.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: runID},
		})
		events := reply.GetHistory().GetEvents()
		if err != nil || len(events) == 0 || len(reply.GetNextPageToken()) != 0 {
			return nil, fmt.Errorf("expected complete forward history for %s: %v", runID, err)
		}
		slices.Reverse(events)
		return events, nil
	}
	before, err := forward(original)
	if err != nil || len(before) != 4 || before[0].GetWorkflowTaskCompletedEventAttributes() == nil {
		return nil, fmt.Errorf("expected four events before continuation, got %d: %v", len(before), err)
	}
	read := func(runID string, size int32, token []byte, want []*historypb.HistoryEvent) ([]byte, error) {
		reply, err := reverse(id, runID, size, token)
		if err != nil || !proto.Equal(reply.GetHistory(), &historypb.History{Events: want}) {
			return nil, fmt.Errorf("reverse run %q expected %d events from %d: %v, %v", runID, len(want), want[0].EventId, reply, err)
		}
		if want[len(want)-1].EventId == 1 && len(reply.NextPageToken) != 0 {
			return nil, fmt.Errorf("reverse run %q retained a terminal cursor", runID)
		}
		return reply.NextPageToken, nil
	}
	saved, err := read("", 1, nil, before[:1])
	if err != nil {
		return nil, err
	}
	if err := checkLiveReverseCursor(saved, original, before[0], 3); err != nil {
		return nil, err
	}
	if err := env.Client.SignalWorkflow(ctx, id, original, finishSignal, "continue"); err != nil {
		return nil, err
	}
	if err := wantResult(ctx, run, "completed:successor"); err != nil {
		return nil, err
	}
	closed, err := forward(original)
	if err != nil {
		return nil, err
	}
	successor := closed[0].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
	if successor == "" || successor == original {
		return nil, fmt.Errorf("expected distinct successor of %s", original)
	}
	next, err := forward(successor)
	if err != nil {
		return nil, err
	}
	if next[0].GetWorkflowExecutionCompletedEventAttributes() == nil || next[len(next)-1].GetWorkflowExecutionStartedEventAttributes().GetContinuedExecutionRunId() != original {
		return nil, fmt.Errorf("successor %s missing completion or predecessor link", successor)
	}
	return func() error {
		second, err := read("", 1, saved, before[1:2])
		if err != nil {
			return err
		}
		if err := checkLiveReverseCursor(second, original, before[0], 2); err != nil {
			return err
		}
		if _, err := read("", 1, second, before[2:]); err != nil {
			return err
		}
		if _, err := read(original, 100, nil, closed); err != nil {
			return err
		}
		for _, runID := range []string{successor, ""} {
			if _, err := read(runID, 100, nil, next); err != nil {
				return err
			}
		}
		_, err = reverse(id, successor, 1, saved)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "RunId in the request does not match the NextPageToken." {
			return fmt.Errorf("successor with predecessor cursor: %v", err)
		}
		_, err = read(original, 100, saved, before[1:])
		return err
	}, nil
}
