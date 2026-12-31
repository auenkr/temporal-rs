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
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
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
			return fmt.Errorf("requires disposable Actions SQL")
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
		reverse := func(workflowID, runID string, size int32, token []byte) (*workflowservice.GetWorkflowExecutionHistoryReverseResponse, error) {
			conn, err := historyConn(ctx)
			if err != nil {
				return nil, err
			}
			defer conn.Close()
			reply, err := historyservice.NewHistoryServiceClient(conn).GetWorkflowExecutionHistoryReverse(ctx, &historyservice.GetWorkflowExecutionHistoryReverseRequest{
				NamespaceId: ns.GetNamespaceInfo().GetId(),
				Request: &workflowservice.GetWorkflowExecutionHistoryReverseRequest{
					Namespace: env.Namespace, Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: runID},
					MaximumPageSize: size, NextPageToken: token,
				},
			})
			return reply.GetResponse(), err
		}
		read := func(runID string, size int32, token []byte) (*workflowservice.GetWorkflowExecutionHistoryReverseResponse, error) {
			return reverse(run.GetID(), runID, size, token)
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
		// Leave the first workflow task pending so each signal adds exactly one event.
		svc := env.Client.WorkflowService()
		id := uuid.NewString()
		start, err := svc.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace: env.Namespace, WorkflowId: id, RequestId: uuid.NewString(),
			WorkflowType: &commonpb.WorkflowType{Name: "reverse-append"}, TaskQueue: &taskqueuepb.TaskQueue{Name: id},
		})
		if err != nil {
			return err
		}
		live := &commonpb.WorkflowExecution{WorkflowId: id, RunId: start.RunId}
		signal := func(name string) error {
			_, err := svc.SignalWorkflowExecution(ctx, &workflowservice.SignalWorkflowExecutionRequest{
				Namespace: env.Namespace, WorkflowExecution: live, SignalName: name, RequestId: uuid.NewString(),
			})
			return err
		}
		for _, name := range []string{"seed-1", "seed-2"} {
			if err := signal(name); err != nil {
				return err
			}
		}
		snapshot := func(count int) ([]*historypb.HistoryEvent, error) {
			fwd, err := svc.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: env.Namespace, Execution: live,
			})
			events := fwd.GetHistory().GetEvents()
			if err != nil || len(events) != count || len(fwd.GetNextPageToken()) != 0 {
				return nil, fmt.Errorf("expected %d live events, got %d: %v", count, len(events), err)
			}
			want := make([]*historypb.HistoryEvent, count)
			for i, event := range events {
				if event.EventId != int64(i+1) {
					return nil, fmt.Errorf("live event %d at forward offset %d", event.EventId, i)
				}
				want[count-1-i] = event
			}
			return want, nil
		}
		var frozen []*historypb.HistoryEvent
		var liveToken []byte
		var saved, relayed []byte
		var verifyChain func() error
		var verifyReset, verifyDeletedBase, verifyNested func() error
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
			if phase > 0 {
				if err := signal(fmt.Sprintf("after-swap-%d", phase)); err != nil {
					return err
				}
				token := liveToken
				for offset := 1; offset < len(frozen); {
					end := offset + 1
					if frozen[offset].EventId == 2 {
						end++ // Started and scheduled share a persistence batch.
					}
					reply, err := reverse(id, "", 1, token)
					if err != nil || !proto.Equal(reply.GetHistory(), &historypb.History{Events: frozen[offset:end]}) {
						return fmt.Errorf("live resume at offset %d: %v, %v", offset, reply, err)
					}
					token = reply.NextPageToken
					if end == len(frozen) {
						if len(token) != 0 {
							return fmt.Errorf("live cursor survived event one")
						}
					} else if err := checkLiveReverseCursor(token, live.RunId, frozen[0], frozen[end].EventId); err != nil {
						return err
					}
					offset = end
				}
				replay, err := reverse(id, live.RunId, 100, liveToken)
				if err != nil || !proto.Equal(replay.GetHistory(), &historypb.History{Events: frozen[1:]}) || len(replay.GetNextPageToken()) != 0 {
					return fmt.Errorf("live reverse replay: %v, %v", replay, err)
				}
			}
			frozen, err = snapshot(4 + 2*phase)
			if err != nil {
				return err
			}
			fresh, err := reverse(id, live.RunId, 100, nil)
			if err != nil || !proto.Equal(fresh.GetHistory(), &historypb.History{Events: frozen}) || len(fresh.GetNextPageToken()) != 0 {
				return fmt.Errorf("fresh live reverse: %v, %v", fresh, err)
			}
			if phase > 0 {
				fmt.Printf("live reverse phase=%d frozen_tip=%d fresh_tip=%d replay=ok\n", phase, len(frozen)-2, len(frozen))
			}
			if verifyChain != nil {
				if err := verifyNested(); err != nil {
					return fmt.Errorf("reverse nested reset phase %d: %w", phase, err)
				}
				fmt.Printf("reverse nested reset phase=%d history=%s forks=4,7 replay=ok\n", phase, side)
				if err := verifyReset(); err != nil {
					return fmt.Errorf("reverse reset phase %d: %w", phase, err)
				}
				fmt.Printf("reverse reset phase=%d history=%s shared=3 replay=ok\n", phase, side)
				if err := verifyDeletedBase(); err != nil {
					return fmt.Errorf("reverse deleted base phase %d: %w", phase, err)
				}
				fmt.Printf("reverse deleted base phase=%d history=%s old=NotFound shared=3 replay=ok\n", phase, side)
				if err := verifyChain(); err != nil {
					return fmt.Errorf("reverse continue phase %d: %w", phase, err)
				}
				fmt.Printf("reverse continue phase=%d history=%s original=isolated successor=verified replay=ok\n", phase, side)
			}
			if phase == 1 || phase == 2 {
				verifyNested, err = prepareNestedReverseReset(ctx, env, reverse)
				if err != nil {
					return err
				}
				verifyReset, err = prepareReverseReset(ctx, env, reverse, "")
				if err != nil {
					return err
				}
				verifyDeletedBase, err = prepareReverseReset(ctx, env, reverse, ns.GetNamespaceInfo().GetId())
				if err != nil {
					return err
				}
				verifyChain, err = prepareReverseContinue(ctx, env, reverse)
				if err != nil {
					return err
				}
			}
			if phase < 3 {
				first, err := reverse(id, live.RunId, 1, nil)
				if err != nil || !proto.Equal(first.GetHistory(), &historypb.History{Events: frozen[:1]}) {
					return fmt.Errorf("live reverse first page: %v, %v", first, err)
				}
				liveToken = first.NextPageToken
				if err := checkLiveReverseCursor(liveToken, live.RunId, frozen[0], frozen[1].EventId); err != nil {
					return err
				}
				if err := signal(fmt.Sprintf("before-swap-%d", phase)); err != nil {
					return err
				}
			}
		}
		return nil
	}}
}

func checkLiveReverseCursor(token []byte, runID string, tip *historypb.HistoryEvent, next int64) error {
	cursor := &tokenspb.HistoryContinuation{}
	if err := proto.Unmarshal(token, cursor); err != nil {
		return err
	}
	item := cursor.GetVersionHistoryItem()
	if cursor.RunId != runID || cursor.FirstEventId != 1 || cursor.NextEventId != next || len(cursor.PersistenceToken) == 0 ||
		len(cursor.BranchToken) == 0 || item.GetEventId() != tip.EventId || item.GetVersion() != tip.Version {
		return fmt.Errorf("expected live reverse tip %d next %d, got %v", tip.EventId, next, cursor)
	}
	return nil
}
