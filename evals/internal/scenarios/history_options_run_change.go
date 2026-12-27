package scenarios

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type receiverChanges struct {
	env  *Env
	runs []*common.WorkflowExecution
}

func (changes *receiverChanges) replace(ctx context.Context) error {
	next, err := startOptionsRun(ctx, changes.env, changes.runs[0].WorkflowId, "options-receiver")
	if err != nil {
		return err
	}
	for _, previous := range changes.runs {
		if next.RunId == "" || previous.RunId == next.RunId {
			return fmt.Errorf("invalid replacement run %q", next.RunId)
		}
	}
	changes.runs = append(changes.runs, next)
	return nil
}

func (proxy *signalProxy) changeReceiver(ctx context.Context, request *history.SignalWorkflowExecutionRequest, revision int64) (*history.SignalWorkflowExecutionResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	changes := proxy.changes
	runIndex := len(changes.runs) - 1
	current := changes.runs[runIndex]
	signal := request.GetSignalRequest()
	if signal.GetWorkflowExecution().GetRunId() != "" || signal.GetNamespace() != changes.env.Namespace || signal.GetHeader() != nil {
		return nil, fmt.Errorf("unexpected run selector or signal envelope: %v", signal)
	}
	first := proxy.attempts%2 == 1
	forward := !first || revision == 32 || revision == 34
	var response *history.SignalWorkflowExecutionResponse
	if forward {
		var err error
		response, err = proxy.client.SignalWorkflowExecution(ctx, request)
		if revision == 33 && !first {
			if status.Code(err) != codes.NotFound {
				return nil, fmt.Errorf("closed fresh signal: expected NotFound, got %v %v", response, err)
			}
			fmt.Printf("TRANSPORT attempt=%d revision=33 closed=NotFound\n", proxy.attempts)
			return nil, err
		}
		event := response.GetLink().GetWorkflowEvent()
		ref := event.GetRequestIdRef()
		if err != nil || event.GetRunId() != current.RunId || event.GetWorkflowId() != current.WorkflowId || event.GetNamespace() != changes.env.Namespace || ref.GetRequestId() != signal.GetRequestId() || ref.GetEventType() != enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			return nil, fmt.Errorf("revision %d expected run %s: %v %v", revision, current.RunId, response, err)
		}
	}
	if first {
		if err := changes.env.Client.TerminateWorkflow(ctx, current.WorkflowId, current.RunId, "reactivation retry boundary"); err != nil {
			return nil, fmt.Errorf("terminate revision %d: %w", revision, err)
		}
		if revision <= 32 {
			if err := changes.replace(ctx); err != nil {
				return nil, err
			}
		}
		if err := proxy.disconnect(ctx); err != nil {
			return nil, err
		}
	}
	fmt.Printf("TRANSPORT attempt=%d revision=%d run=%d forwarded=%t dropped=%t\n", proxy.attempts, revision, runIndex, forward, first)
	if !forward {
		return &history.SignalWorkflowExecutionResponse{}, nil
	}
	return response, nil
}

func (probe *HistoryOptions) checkReceiverChanges(ctx context.Context, env *Env, client history.HistoryServiceClient) error {
	expected := [][]int64{nil, {31, 32}, {32}, {34}}
	if len(probe.changes.runs) != len(expected) {
		return fmt.Errorf("unexpected receiver runs: %v", probe.changes.runs)
	}
	for index, run := range probe.changes.runs {
		var ids []string
		for _, revision := range expected[index] {
			ids = append(ids, uuid.NewSHA1(uuid.Nil, fmt.Appendf(nil, "reactivation-signal:%d", revision)).String())
		}
		receiver := resetWorkflow{env: env, id: run.WorkflowId}
		events, err := receiver.history(ctx, run.RunId)
		if err != nil || len(events) == 0 || events[len(events)-1].GetEventType() != enums.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED {
			return fmt.Errorf("run %d not terminated: %v", index, err)
		}
		count := 0
		for _, event := range events {
			if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
				if count >= len(ids) || !proto.Equal(signal, &historypb.WorkflowExecutionSignaledEventAttributes{SignalName: "reactivate-version", Identity: "history-service", RequestId: ids[count]}) {
					return fmt.Errorf("run %d unexpected signal %v", index, signal)
				}
				count++
			}
		}
		state, err := client.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: run})
		stored := state.GetDatabaseMutableState()
		actual := stored.GetSignalRequestedIds()
		slices.Sort(actual)
		slices.Sort(ids)
		if err != nil || stored == nil || count != len(ids) || int(stored.GetExecutionInfo().GetSignalCount()) != count || !slices.Equal(actual, ids) {
			return fmt.Errorf("run %d history count %d stored %v want %v: %v", index, count, actual, ids, err)
		}
	}
	fmt.Printf("REACTIVATION pins=%d terminated-runs=%v\n", len(probe.senders), expected)
	return nil
}
