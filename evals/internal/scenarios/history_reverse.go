package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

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

func HistoryReverse(original string) Scenario {
	return Scenario{Name: "history_reverse", Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
			return fmt.Errorf("requires disposable Actions PostgreSQL")
		}
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		input := uuid.NewString()
		run, err := env.start(ctx, completeWorkflow, input)
		if err != nil {
			return err
		}
		if err := wantResult(ctx, run, "completed:"+input); err != nil {
			return err
		}
		ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
		read := func(runID string, size int32, token []byte) (*workflowservice.GetWorkflowExecutionHistoryReverseResponse, error) {
			conn, err := historyConn(ctx)
			if err != nil {
				return nil, err
			}
			defer conn.Close()
			reply, err := historyservice.NewHistoryServiceClient(conn).GetWorkflowExecutionHistoryReverse(ctx, &historyservice.GetWorkflowExecutionHistoryReverseRequest{
				NamespaceId: ns.GetNamespaceInfo().GetId(),
				Request: &workflowservice.GetWorkflowExecutionHistoryReverseRequest{
					Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: runID},
					MaximumPageSize: size, NextPageToken: token,
				},
			})
			return reply.GetResponse(), err
		}
		full, err := read(run.GetRunID(), 100, nil)
		if err != nil || len(full.GetHistory().GetEvents()) != 5 || len(full.GetNextPageToken()) != 0 {
			return fmt.Errorf("expected five reverse events without cursor: %v, %v", full, err)
		}
		forward, err := env.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
			Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
		})
		if err != nil || len(forward.GetHistory().GetEvents()) != 5 || len(forward.GetNextPageToken()) != 0 {
			return fmt.Errorf("expected five forward events without cursor: %v, %v", forward, err)
		}
		for index, event := range full.History.Events {
			if event.EventId != int64(5-index) || !proto.Equal(event, forward.History.Events[4-index]) {
				return fmt.Errorf("reverse event %d at offset %d disagrees with forward history", event.EventId, index)
			}
		}
		var saved, relayed []byte
		for phase, side := range []string{original, original, cluster.Go, original} {
			if phase > 0 {
				if err := env.Cluster.SwapHistory(ctx, side); err != nil {
					return err
				}
			}
			fmt.Printf("reverse phase=%d history=%s pid=%d\n", phase, side, env.Cluster.PIDs()["history"])
			page := func(token []byte, expected []*historypb.HistoryEvent) ([]byte, error) {
				reply, err := read("", 1, token)
				if err != nil || !proto.Equal(reply.GetHistory(), &historypb.History{Events: expected}) {
					return nil, fmt.Errorf("reverse page ending at %d: %v, %v", expected[len(expected)-1].EventId, reply, err)
				}
				next := expected[len(expected)-1].EventId - 1
				if next == 0 {
					if len(reply.NextPageToken) != 0 {
						return nil, fmt.Errorf("unexpected terminal cursor")
					}
					return nil, nil
				}
				cursor := &tokenspb.HistoryContinuation{}
				if err := proto.Unmarshal(reply.NextPageToken, cursor); err != nil || cursor.RunId != run.GetRunID() || cursor.FirstEventId != 1 || cursor.NextEventId != next || len(cursor.BranchToken) == 0 || len(cursor.PersistenceToken) == 0 {
					return nil, fmt.Errorf("invalid reverse cursor before event %d: %v", next, err)
				}
				tip := full.History.Events[0]
				if cursor.GetVersionHistoryItem().GetEventId() != tip.EventId || cursor.GetVersionHistoryItem().GetVersion() != tip.Version {
					return nil, fmt.Errorf("reverse cursor lost branch tip before event %d", next)
				}
				return reply.NextPageToken, nil
			}
			if phase > 0 {
				if phase >= 2 {
					// The previous host advanced a cursor issued two hosts ago.
					if _, err := page(relayed, full.History.Events[3:]); err != nil {
						return fmt.Errorf("resume relayed reverse cursor: %w", err)
					}
				}
				second, err := page(saved, full.History.Events[2:3])
				if err != nil {
					return err
				}
				if _, err := page(second, full.History.Events[3:]); err != nil {
					return err
				}
				relayed = second
				// Replay the original bytes with the matching explicit run. A limit
				// of two must include both the singleton and the whole final batch.
				resized, err := read(run.GetRunID(), 2, saved)
				if err != nil || !proto.Equal(resized.GetHistory(), &historypb.History{Events: full.History.Events[2:]}) || len(resized.GetNextPageToken()) != 0 {
					return fmt.Errorf("%s resized reverse replay: %v, %v", side, resized, err)
				}
				fmt.Printf("reverse phase=%d relayed=%t resized_ids=[3,2,1] exhausted=true\n", phase, phase >= 2)
				reloaded, err := read(run.GetRunID(), 100, nil)
				if err != nil || !proto.Equal(full, reloaded) {
					return fmt.Errorf("%s full reverse response changed after takeover: %v, %v", side, reloaded, err)
				}
			}
			saved, err = page(nil, full.History.Events[:2])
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
				if _, err := read(check.runID, 1, check.token); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != check.want {
					return fmt.Errorf("expected InvalidArgument %q, got %v", check.want, err)
				}
			}
		}
		return nil
	}}
}
