package scenarios

import (
	"context"
	"fmt"
	"os"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	h "go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type childCloseProbe struct {
	order  string
	replay func(string) error
}

func recordChildCloseRace(ctx context.Context, env *Env) error {
	probes := []childCloseProbe{{order: "receipt-first"}, {order: "close-first"}, {order: "race"}}
	for index := range probes {
		if err := historyChildFixture(ctx, env, &probes[index]); err != nil {
			return fmt.Errorf("%s: %w", probes[index].order, err)
		}
	}
	if err := historyVerifyChild(ctx, env); err != nil {
		return err
	}
	for _, owner := range []string{cluster.Go, os.Getenv("HISTORY_IMPL")} {
		for _, probe := range probes {
			if err := probe.replay(owner); err != nil {
				return fmt.Errorf("%s replay on %s: %w", probe.order, owner, err)
			}
		}
		if owner == cluster.Go && os.Getenv("HISTORY_IMPL") != cluster.Go {
			if err := env.Cluster.SwapHistory(ctx, os.Getenv("HISTORY_IMPL")); err != nil {
				return err
			}
		} else {
			break
		}
	}
	return nil
}

func (probe *childCloseProbe) run(ctx context.Context, env *Env, ns string, parent, child client.WorkflowRun, pending *persistencepb.ChildExecutionInfo, info *persistencepb.WorkflowExecutionInfo) error {
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	host := h.NewHistoryServiceClient(conn)
	result, err := converter.GetDefaultDataConverter().ToPayloads("receipt-" + probe.order)
	if err != nil {
		return err
	}
	req := &h.RecordChildExecutionCompletedRequest{
		NamespaceId: ns, ParentExecution: &commonpb.WorkflowExecution{WorkflowId: parent.GetID(), RunId: parent.GetRunID()},
		ChildExecution:    &commonpb.WorkflowExecution{WorkflowId: child.GetID(), RunId: child.GetRunID()},
		ParentInitiatedId: info.ParentInitiatedId, ParentInitiatedVersion: info.ParentInitiatedVersion,
		ChildFirstExecutionRunId: child.GetRunID(), Clock: info.ParentClock,
		CompletionEvent: &historypb.HistoryEvent{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
				WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{Result: result},
			}},
	}
	receipt := func(svc h.HistoryServiceClient) (bool, error) {
		response, err := svc.RecordChildExecutionCompleted(ctx, req)
		if err == nil && proto.Equal(response, &h.RecordChildExecutionCompletedResponse{}) {
			return true, nil
		}
		if response == nil && status.Code(err) == codes.NotFound && status.Convert(err).Message() == "workflow execution already completed" {
			if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.NotFound); ok {
				return false, nil
			}
		}
		return false, fmt.Errorf("unexpected receipt: %v, %v", response, err)
	}
	terminate := func() error {
		response, err := host.TerminateWorkflowExecution(ctx, &h.TerminateWorkflowExecutionRequest{NamespaceId: ns,
			TerminateRequest: &workflowservice.TerminateWorkflowExecutionRequest{Namespace: env.Namespace, WorkflowExecution: req.ParentExecution, Identity: "close-race", Reason: probe.order}})
		if err != nil || !proto.Equal(response, &h.TerminateWorkflowExecutionResponse{}) {
			return fmt.Errorf("termination: %v, %v", response, err)
		}
		return nil
	}
	var accepted bool
	switch probe.order {
	case "receipt-first":
		accepted, err = receipt(host)
		if err != nil || !accepted {
			return fmt.Errorf("expected receipt before termination: %v", err)
		}
		err = terminate()
	case "close-first":
		if err := terminate(); err != nil {
			return err
		}
		accepted, err = receipt(host)
		if accepted {
			return fmt.Errorf("accepted after termination")
		}
	case "race":
		start := make(chan struct{})
		closed := make(chan error, 1)
		go func() {
			<-start
			closed <- terminate()
		}()
		close(start)
		accepted, err = receipt(host)
		if closeErr := <-closed; closeErr != nil {
			return closeErr
		}
	}
	if err != nil {
		return err
	}
	var snapshot *historypb.History
	check := func(owner string) error {
		iter := env.Client.GetWorkflowHistory(ctx, parent.GetID(), parent.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		log := &historypb.History{}
		var completed, terminated int64
		for iter.HasNext() {
			event, err := iter.Next()
			if err != nil {
				return err
			}
			if terminated != 0 || event.EventId != int64(len(log.Events))+1 {
				return fmt.Errorf("event gap or event after termination at %d", event.EventId)
			}
			log.Events = append(log.Events, event)
			switch event.EventType {
			case enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED:
				attrs := event.GetChildWorkflowExecutionCompletedEventAttributes()
				if completed != 0 || attrs.GetInitiatedEventId() != pending.InitiatedEventId || attrs.GetStartedEventId() != pending.StartedEventId || !proto.Equal(attrs.GetWorkflowExecution(), req.ChildExecution) || !proto.Equal(attrs.GetResult(), result) {
					return fmt.Errorf("invalid or duplicate child completion: %v", event)
				}
				completed = event.EventId
			case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
				if event.GetWorkflowExecutionTerminatedEventAttributes().GetReason() != probe.order {
					return fmt.Errorf("wrong termination: %v", event)
				}
				terminated = event.EventId
			}
		}
		if terminated == 0 || accepted != (completed != 0) || (snapshot != nil && !proto.Equal(snapshot, log)) {
			return fmt.Errorf("unstable parent history accepted=%t completed=%d terminated=%d", accepted, completed, terminated)
		}
		snapshot = log
		fmt.Printf("child-close owner=%s order=%s accepted=%t completed=%d terminated=%d parent=%s\n", owner, probe.order, accepted, completed, terminated, parent.GetRunID())
		return nil
	}
	if err := check(os.Getenv("HISTORY_IMPL")); err != nil {
		return err
	}
	probe.replay = func(owner string) error {
		fresh, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer fresh.Close()
		if ok, err := receipt(h.NewHistoryServiceClient(fresh)); err != nil || ok {
			return fmt.Errorf("closed replay accepted=%t: %v", ok, err)
		}
		return check(owner)
	}
	return probe.replay(os.Getenv("HISTORY_IMPL"))
}
