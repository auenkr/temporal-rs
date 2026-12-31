package scenarios

import (
	"bytes"
	"context"
	"fmt"

	"github.com/google/uuid"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func prepareForwardReset(ctx context.Context, env *Env, forward func(context.Context, string, string, []byte, int32, bool) (*historypb.History, []byte, error)) (func() error, error) {
	id := uuid.NewString()
	w := resetWorkflow{env: env, id: id, queue: id}
	base, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id}, "reset")
	if err != nil {
		return nil, err
	}
	old := base.GetRunID()
	if err := w.completeTask(ctx, old, false); err != nil {
		return nil, err
	}
	fork, err := w.reset(ctx, old, uuid.NewString())
	if err != nil || fork == "" || fork == old {
		return nil, fmt.Errorf("reset returned %q: %v", fork, err)
	}
	events, err := w.history(ctx, fork)
	if err != nil || len(events) != 5 || events[3].GetWorkflowTaskFailedEventAttributes() == nil {
		return nil, fmt.Errorf("expected reset failure at four: %v, %v", events, err)
	}
	first := func(run string) ([]byte, *tokenspb.HistoryContinuation, error) {
		history, raw, err := forward(ctx, id, run, nil, 1, false)
		if err != nil || !proto.Equal(history, &historypb.History{Events: events[:2]}) {
			return nil, nil, fmt.Errorf("shared first page: %v, %v", history, err)
		}
		cursor := &tokenspb.HistoryContinuation{}
		if err := proto.Unmarshal(raw, cursor); err != nil || cursor.RunId != run || len(cursor.PersistenceToken) == 0 || len(cursor.BranchToken) == 0 {
			return nil, nil, fmt.Errorf("invalid forward cursor: %v, %v", cursor, err)
		}
		return raw, cursor, nil
	}
	_, original, err := first(old)
	if err != nil {
		return nil, err
	}
	saved, current, err := first(fork)
	if err != nil {
		return nil, err
	}
	var branch persistencepb.HistoryBranch
	if err := proto.Unmarshal(current.BranchToken, &branch); err != nil || len(branch.Ancestors) != 1 || branch.Ancestors[0].EndNodeId != 4 {
		return nil, fmt.Errorf("expected inherited prefix: %v, %v", &branch, err)
	}
	// Retain tree and branch identity but omit the range needed to read event 3.
	branch.Ancestors = nil
	stale, err := proto.Marshal(&branch)
	if err != nil {
		return nil, err
	}
	withBranch := func(token []byte) ([]byte, error) {
		copy := proto.Clone(current).(*tokenspb.HistoryContinuation)
		copy.BranchToken = token
		return proto.Marshal(copy)
	}
	return func() error {
		for _, check := range []struct {
			run    string
			branch []byte
			want   string
		}{
			{"", nil, "Invalid NextPageToken."},
			{old, nil, "RunId in the request does not match the NextPageToken."},
			{fork, original.BranchToken, "request branchToken is not current."},
		} {
			raw, err := withBranch(check.branch)
			if err != nil {
				return err
			}
			if _, _, err := forward(ctx, id, check.run, raw, 1, false); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != check.want {
				return fmt.Errorf("expected InvalidArgument %q, got %v", check.want, err)
			}
		}
		raw, err := withBranch(stale)
		if err != nil {
			return err
		}
		history, next, err := forward(ctx, id, "", raw, 1, false)
		if err != nil || !proto.Equal(history, &historypb.History{Events: events[2:3]}) {
			return fmt.Errorf("resume inherited event: %v, %v", history, err)
		}
		var repaired tokenspb.HistoryContinuation
		if err := proto.Unmarshal(next, &repaired); err != nil || repaired.RunId != fork || !bytes.Equal(repaired.BranchToken, current.BranchToken) || len(repaired.PersistenceToken) == 0 {
			return fmt.Errorf("missing canonical reset branch: %v, %v", &repaired, err)
		}
		for _, replay := range []struct {
			token []byte
			start int
		}{{next, 3}, {saved, 2}, {raw, 2}} {
			history, tail, err := forward(ctx, id, fork, replay.token, 100, false)
			if err != nil || len(tail) != 0 || !proto.Equal(history, &historypb.History{Events: events[replay.start:]}) {
				return fmt.Errorf("reset suffix from offset %d: %v, %v", replay.start, history, err)
			}
		}
		return nil
	}, nil
}
