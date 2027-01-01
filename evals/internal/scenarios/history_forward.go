package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func HistoryForward(original string) Scenario {
	return Scenario{Name: "history_forward", Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
			return fmt.Errorf("requires disposable Actions PostgreSQL")
		}
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		run, err := env.start(ctx, waitWorkflow)
		if err != nil {
			return err
		}
		if err := env.waitForState(ctx, run, waiting); err != nil {
			return err
		}
		snapshot := func() ([]*historypb.HistoryEvent, error) {
			reply, err := env.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
			})
			if err != nil || len(reply.GetNextPageToken()) != 0 {
				return nil, fmt.Errorf("expected one frontend page: %v", err)
			}
			return reply.GetHistory().GetEvents(), nil
		}
		open, err := snapshot()
		if err != nil || len(open) != 4 || open[3].GetWorkflowTaskCompletedEventAttributes() == nil {
			return fmt.Errorf("expected four settled events: %v, %v", open, err)
		}
		ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
		forward := func(ctx context.Context, workflowID, runID string, token []byte, size int32, wait bool) (*historypb.History, []byte, error) {
			conn, err := historyConn(ctx)
			if err != nil {
				return nil, nil, err
			}
			defer conn.Close()
			reply, err := historyservice.NewHistoryServiceClient(conn).GetWorkflowExecutionHistory(ctx, &historyservice.GetWorkflowExecutionHistoryRequest{
				NamespaceId: ns.GetNamespaceInfo().GetId(),
				Request: &workflowservice.GetWorkflowExecutionHistoryRequest{
					Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
					MaximumPageSize: size, NextPageToken: token, WaitNewEvent: wait,
				},
			})
			history := reply.GetHistory()
			if history == nil {
				history = reply.GetResponse().GetHistory()
			}
			return history, reply.GetResponse().GetNextPageToken(), err
		}
		read := func(ctx context.Context, runID string, token []byte, size int32) (*historypb.History, []byte, error) {
			return forward(ctx, run.GetID(), runID, token, size, true)
		}
		page := func(ctx context.Context, saved []byte, size int32, expected []*historypb.HistoryEvent, first int64) ([]byte, error) {
			history, next, err := read(ctx, "", saved, size)
			if err != nil || !proto.Equal(history, &historypb.History{Events: expected}) {
				return nil, fmt.Errorf("forward page expected %d events, got %v: %v", len(expected), history, err)
			}
			cursor := &tokenspb.HistoryContinuation{}
			if err := proto.Unmarshal(next, cursor); err != nil || cursor.RunId != run.GetRunID() || !cursor.IsWorkflowRunning || cursor.FirstEventId != first || cursor.NextEventId != 5 || cursor.GetVersionHistoryItem().GetEventId() != 4 || len(cursor.BranchToken) == 0 || (len(cursor.PersistenceToken) > 0) != (size == 1) {
				return nil, fmt.Errorf("unexpected open continuation: %v, %v", cursor, err)
			}
			return next, nil
		}
		var saved, poll []byte
		var verifyReset, verifyResetWait, verifyContinueWait func() error
		for phase, side := range []string{original, original, cluster.Go, original} {
			if phase > 0 {
				if err := env.Cluster.SwapHistory(ctx, side); err != nil {
					return err
				}
				resumed, err := page(ctx, saved, 100, open[2:], 1)
				if err != nil {
					return fmt.Errorf("%s resume: %w", side, err)
				}
				if phase == 1 {
					poll = resumed
				}
				for _, limit := range []time.Duration{8 * time.Second, 2 * time.Second} {
					pollCtx, cancel := context.WithTimeout(ctx, limit)
					start := time.Now()
					poll, err = page(pollCtx, poll, 100, nil, 5)
					elapsed := time.Since(start)
					cancel()
					fmt.Printf("forward phase=%d history=%s caller=%s elapsed=%s\n", phase, side, limit, elapsed)
					want := min(3*time.Second, limit-time.Second)
					if err != nil || elapsed < want-500*time.Millisecond || elapsed > want+1500*time.Millisecond {
						return fmt.Errorf("%s expected empty poll after %s, got %s: %v", side, want, elapsed, err)
					}
				}
			}
			if verifyReset != nil {
				if err := verifyContinueWait(); err != nil {
					return fmt.Errorf("forward continue wait phase %d: %w", phase, err)
				}
				if err := verifyResetWait(); err != nil {
					return fmt.Errorf("forward reset wait phase %d: %w", phase, err)
				}
				if err := verifyReset(); err != nil {
					return fmt.Errorf("forward reset phase %d: %w", phase, err)
				}
				fmt.Printf("forward reset phase=%d history=%s metadata=replaced replay=ok\n", phase, side)
			}
			if phase == 1 || phase == 2 {
				verifyContinueWait, err = prepareForwardWait(ctx, env, ns.GetNamespaceInfo().GetId(), true)
				if err != nil {
					return err
				}
				verifyResetWait, err = prepareForwardWait(ctx, env, ns.GetNamespaceInfo().GetId(), false)
				if err != nil {
					return err
				}
				verifyReset, err = prepareForwardReset(ctx, env, forward)
				if err != nil {
					return err
				}
			}
			saved, err = page(ctx, nil, 1, open[:2], 1)
			if err != nil {
				return err
			}
			for _, check := range []struct {
				runID string
				token []byte
				want  string
			}{
				{run.GetRunID(), []byte{0xff}, "Invalid NextPageToken."},
				{uuid.NewString(), saved, "RunId in the request does not match the NextPageToken."},
			} {
				if _, _, err := read(ctx, check.runID, check.token, 1); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != check.want {
					return fmt.Errorf("expected InvalidArgument %q, got %v", check.want, err)
				}
			}
		}
		if err := env.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "done"); err != nil {
			return err
		}
		if err := wantResult(ctx, run, "done"); err != nil {
			return err
		}
		closed, err := snapshot()
		if err != nil || len(closed) <= len(open) || closed[len(closed)-1].GetWorkflowExecutionCompletedEventAttributes() == nil {
			return fmt.Errorf("missing terminal event: %v", err)
		}
		history, next, err := read(ctx, "", poll, 100)
		if err != nil || len(next) != 0 || !proto.Equal(history, &historypb.History{Events: closed[len(open):]}) {
			return fmt.Errorf("expected exact terminal suffix and no token: %v, %v", history, err)
		}
		return nil
	}}
}
