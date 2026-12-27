package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/proto"
)

type closePollSent chan struct{}

func (sent closePollSent) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (sent closePollSent) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (sent closePollSent) HandleConn(context.Context, stats.ConnStats) {}

func (sent closePollSent) HandleRPC(_ context.Context, event stats.RPCStats) {
	if _, ok := event.(*stats.OutPayload); ok {
		select {
		case sent <- struct{}{}:
		default:
		}
	}
}

func HistoryClose(original string) Scenario {
	return Scenario{Name: "history_close", Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
			return fmt.Errorf("requires disposable Actions PostgreSQL")
		}
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
		for _, target := range []string{cluster.Go, original} {
			run, err := env.start(ctx, waitWorkflow)
			if err != nil {
				return err
			}
			if err := env.waitForState(ctx, run, waiting); err != nil {
				return err
			}
			type result struct {
				history *historypb.History
				token   []byte
				err     error
			}
			poll := func(ctx context.Context, token []byte, opts ...grpc.DialOption) result {
				conn, err := historyConn(ctx, opts...)
				if err != nil {
					return result{err: err}
				}
				defer conn.Close()
				reply, err := historyservice.NewHistoryServiceClient(conn).GetWorkflowExecutionHistory(ctx, &historyservice.GetWorkflowExecutionHistoryRequest{
					NamespaceId: ns.GetNamespaceInfo().GetId(),
					Request: &workflowservice.GetWorkflowExecutionHistoryRequest{
						Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID()},
						WaitNewEvent: true, MaximumPageSize: 1, NextPageToken: token,
						HistoryEventFilterType: enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
					},
				})
				history := reply.GetHistory()
				if history == nil {
					history = reply.GetResponse().GetHistory()
				}
				return result{history, reply.GetResponse().GetNextPageToken(), err}
			}
			short, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
			start := time.Now()
			initial := poll(short, nil)
			cancel()
			cursor := &tokenspb.HistoryContinuation{}
			if initial.err != nil || time.Since(start) < time.Second || len(initial.history.GetEvents()) != 0 || proto.Unmarshal(initial.token, cursor) != nil || !cursor.IsWorkflowRunning || cursor.RunId != run.GetRunID() || cursor.NextEventId != 5 || len(cursor.PersistenceToken) != 0 {
				return fmt.Errorf("expected open close-only timeout: %v, %v", cursor, initial.err)
			}
			if err := env.Cluster.SwapHistory(ctx, target); err != nil {
				return err
			}
			sent := make(closePollSent, 1)
			done := make(chan result, 1)
			go func() { done <- poll(ctx, initial.token, grpc.WithStatsHandler(sent)) }()
			select {
			case <-sent:
			case early := <-done:
				return fmt.Errorf("poll ended before send: %v", early.err)
			case <-ctx.Done():
				return ctx.Err()
			}
			select {
			case early := <-done:
				return fmt.Errorf("close poll returned before signal: %v, %v", early.history, early.err)
			case <-time.After(500 * time.Millisecond):
			}
			start = time.Now()
			if err := env.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "closed"); err != nil {
				return err
			}
			woken := <-done
			elapsed := time.Since(start)
			if woken.err != nil || elapsed >= 5*time.Second || len(woken.token) != 0 || len(woken.history.GetEvents()) != 1 || woken.history.Events[0].GetWorkflowExecutionCompletedEventAttributes() == nil {
				return fmt.Errorf("%s close wake after %s: history=%v token=%d err=%v", target, elapsed, woken.history, len(woken.token), woken.err)
			}
			if err := wantResult(ctx, run, "closed"); err != nil {
				return err
			}
			full, err := env.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
			})
			events := full.GetHistory().GetEvents()
			if err != nil || len(full.GetNextPageToken()) != 0 || len(events) == 0 || !proto.Equal(events[len(events)-1], woken.history.Events[0]) {
				return fmt.Errorf("close event differs from frontend terminal event: %v", err)
			}
			fmt.Printf("close-only cursor resumed on %s, completion woke poll after %s without a token\n", target, elapsed)
		}
		return nil
	}}
}
