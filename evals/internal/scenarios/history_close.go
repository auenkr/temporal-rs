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
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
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
		outcomes := []string{"closed", "continue", "failure", "termination"}
		for phase := range 2 * len(outcomes) {
			outcome := outcomes[phase/2]
			target := []string{cluster.Go, original}[phase%2]
			fmt.Printf("close-only outcome=%s receiver=%s\n", outcome, target)
			run, err := env.start(ctx, closeOutcomeWorkflow)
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
			firstRun := run.GetRunID()
			poll := func(ctx context.Context, runID string, token []byte, opts ...grpc.DialOption) result {
				conn, err := historyConn(ctx, opts...)
				if err != nil {
					return result{err: err}
				}
				defer conn.Close()
				reply, err := historyservice.NewHistoryServiceClient(conn).GetWorkflowExecutionHistory(ctx, &historyservice.GetWorkflowExecutionHistoryRequest{
					NamespaceId: ns.GetNamespaceInfo().GetId(),
					Request: &workflowservice.GetWorkflowExecutionHistoryRequest{
						Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: runID},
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
			initial := poll(short, firstRun, nil)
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
			go func() { done <- poll(ctx, "", initial.token, grpc.WithStatsHandler(sent)) }()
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
			if outcome == "termination" {
				err = env.Client.TerminateWorkflow(ctx, run.GetID(), firstRun, "close termination", "termination detail")
			} else {
				err = env.Client.SignalWorkflow(ctx, run.GetID(), firstRun, finishSignal, outcome)
			}
			if err != nil {
				return err
			}
			woken := <-done
			elapsed := time.Since(start)
			if woken.err != nil || elapsed >= 5*time.Second || len(woken.token) != 0 || len(woken.history.GetEvents()) != 1 {
				return fmt.Errorf("%s close wake after %s: history=%v token=%d err=%v", target, elapsed, woken.history, len(woken.token), woken.err)
			}
			event := woken.history.Events[0]
			wrongRun := uuid.NewString()
			var payload *commonpb.Payloads
			var want string
			switch outcome {
			case "closed":
				payload, want = event.GetWorkflowExecutionCompletedEventAttributes().GetResult(), "closed"
			case "continue":
				attrs := event.GetWorkflowExecutionContinuedAsNewEventAttributes()
				wrongRun = attrs.GetNewExecutionRunId()
				if wrongRun == "" || wrongRun == firstRun {
					return fmt.Errorf("missing distinct successor: %v", event)
				}
				payload, want = attrs.GetInput(), "successor"
				if err := wantResult(ctx, run, "completed:successor"); err != nil {
					return err
				}
				latest, err := env.Client.DescribeWorkflowExecution(ctx, run.GetID(), "")
				if err != nil || latest.GetWorkflowExecutionInfo().GetExecution().GetRunId() != wrongRun {
					return fmt.Errorf("current run does not match successor %s: %v", wrongRun, err)
				}
				successor := poll(ctx, "", nil)
				if successor.err != nil || len(successor.token) != 0 || len(successor.history.GetEvents()) != 1 || successor.history.Events[0].GetWorkflowExecutionCompletedEventAttributes() == nil {
					return fmt.Errorf("current close read did not select completed successor: %v, %v", successor.history, successor.err)
				}
			case "failure":
				failure := event.GetWorkflowExecutionFailedEventAttributes().GetFailure()
				info := failure.GetApplicationFailureInfo()
				if failure.GetMessage() != "close failure" || info.GetType() != "CloseProbe" || !info.GetNonRetryable() {
					return fmt.Errorf("unexpected application failure: %v", event)
				}
				payload, want = info.GetDetails(), "failure detail"
			case "termination":
				attrs := event.GetWorkflowExecutionTerminatedEventAttributes()
				if attrs.GetReason() != "close termination" {
					return fmt.Errorf("unexpected termination: %v", event)
				}
				payload, want = attrs.GetDetails(), "termination detail"
			}
			var got string
			if err := converter.GetDefaultDataConverter().FromPayloads(payload, &got); err != nil || got != want {
				return fmt.Errorf("%s payload got %q want %q: %v", outcome, got, want, err)
			}
			mismatch := poll(ctx, wrongRun, initial.token)
			if status.Code(mismatch.err) != codes.InvalidArgument || status.Convert(mismatch.err).Message() != "RunId in the request does not match the NextPageToken." {
				return fmt.Errorf("wrong run accepted for %s: %v", outcome, mismatch.err)
			}
			for _, runID := range []string{"", firstRun} {
				replay := poll(ctx, runID, initial.token)
				if replay.err != nil || len(replay.token) != 0 || !proto.Equal(replay.history, woken.history) {
					return fmt.Errorf("%s cursor replay changed original close: %v, %v", outcome, replay.history, replay.err)
				}
			}
			full, err := env.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: firstRun},
			})
			events := full.GetHistory().GetEvents()
			if err != nil || len(full.GetNextPageToken()) != 0 || len(events) == 0 || !proto.Equal(events[len(events)-1], woken.history.Events[0]) {
				return fmt.Errorf("close event differs from frontend terminal event: %v", err)
			}
			fmt.Printf("close-only %s run=%s resumed on %s after %s without a token; replay and mismatch verified\n", outcome, firstRun, target, elapsed)
		}
		return nil
	}}
}
