package scenarios

import (
	"context"
	"fmt"
	"os"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	h "go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const historyRecordChildName = "history_record_child"

var HistoryRecordChild = Scenario{Name: historyRecordChildName, Once: true, Run: recordChildCloseRace}

func recordChildRetries(ctx context.Context, env *Env, ns string, parent, child client.WorkflowRun, pending *persistencepb.ChildExecutionInfo, info *persistencepb.WorkflowExecutionInfo, childRow func() (string, error)) error {
	type request = h.RecordChildExecutionCompletedRequest
	base := &request{
		NamespaceId: ns, ParentExecution: &commonpb.WorkflowExecution{WorkflowId: parent.GetID(), RunId: parent.GetRunID()},
		ChildExecution:    &commonpb.WorkflowExecution{WorkflowId: child.GetID(), RunId: child.GetRunID()},
		ParentInitiatedId: info.ParentInitiatedId, ParentInitiatedVersion: info.ParentInitiatedVersion,
		ChildFirstExecutionRunId: child.GetRunID(), Clock: info.ParentClock,
	}
	const absent = "Pending child execution not found."
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := h.NewHistoryServiceClient(conn)
	reject := func(change func(*request), code codes.Code, message string) error {
		input := proto.Clone(base).(*request)
		if change != nil {
			change(input)
		}
		_, err := history.RecordChildExecutionCompleted(ctx, input)
		if status.Code(err) != code || status.Convert(err).Message() != message {
			return fmt.Errorf("expected %s %q for initiation %d, got %v", code, message, input.ParentInitiatedId, err)
		}
		if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.NotFound); code == codes.NotFound && !ok {
			return fmt.Errorf("expected typed NotFound: %v", err)
		}
		return nil
	}
	unchanged := func(before repairRow, expected string) error {
		after, err := readRepair(ctx, ns, parent)
		if err != nil || after.version != before.version || after.next != before.next || !proto.Equal(before.info, after.info) {
			return fmt.Errorf("rejected completion wrote parent version %d -> %d next %d -> %d: %v", before.version, after.version, before.next, after.next, err)
		}
		if got, err := childRow(); err != nil || got != expected {
			return fmt.Errorf("child map changed on rejection: %v", err)
		}
		return nil
	}
	before, err := readRepair(ctx, ns, parent)
	if err != nil {
		return err
	}
	raw, err := childRow()
	if err != nil || raw == "" {
		return fmt.Errorf("missing pending child: %v", err)
	}
	for _, test := range []struct {
		change func(*request)
		code   codes.Code
		text   string
	}{
		{func(req *request) { req.NamespaceId = "" }, codes.InvalidArgument, "Namespace not set on request."},
		{func(req *request) { req.ParentExecution = nil }, codes.InvalidArgument, "WorkflowExecution not set on request."},
		{func(req *request) { req.NamespaceId = "bad" }, codes.InvalidArgument, "Invalid namespace UUID."},
		{func(req *request) { req.ParentInitiatedId = before.next + 100 }, codes.NotFound, absent},
		{func(req *request) { req.ParentInitiatedVersion = 1 << 50 }, codes.NotFound, absent},
		{func(req *request) { req.ChildExecution = nil }, codes.NotFound, absent},
		{func(req *request) { req.ChildExecution.WorkflowId = "unrelated" }, codes.NotFound, absent},
		{func(req *request) { req.ChildFirstExecutionRunId = uuid.NewString() }, codes.NotFound, absent},
	} {
		if err := reject(test.change, test.code, test.text); err != nil {
			return err
		}
	}
	if err := unchanged(before, raw); err != nil {
		return err
	}
	const directResult = "direct-completion"
	result, err := converter.GetDefaultDataConverter().ToPayloads(directResult)
	if err != nil {
		return err
	}
	direct := proto.Clone(base).(*request)
	direct.CompletionEvent = &historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
			WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{Result: result},
		},
	}
	type receipt struct {
		response *h.RecordChildExecutionCompletedResponse
		err      error
	}
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	receipts := make(chan receipt, 2)
	for range 2 {
		go func(input *request) {
			ready <- struct{}{}
			<-start
			response, err := history.RecordChildExecutionCompleted(ctx, input)
			receipts <- receipt{response, err}
		}(proto.Clone(direct).(*request))
	}
	<-ready
	<-ready
	close(start)
	first, second := <-receipts, <-receipts
	if first.err != nil {
		first, second = second, first
	}
	if first.err != nil || !proto.Equal(first.response, &h.RecordChildExecutionCompletedResponse{}) || second.response != nil || status.Code(second.err) != codes.NotFound || status.Convert(second.err).Message() != absent {
		return fmt.Errorf("concurrent child completion expected OK and NotFound: %+v, %+v", first, second)
	}
	if _, ok := serviceerror.FromStatus(status.Convert(second.err)).(*serviceerror.NotFound); !ok {
		return fmt.Errorf("duplicate completion expected typed NotFound: %v", second.err)
	}
	if err := env.waitForState(ctx, parent, "recorded"); err != nil {
		return err
	}
	if got, err := childRow(); err != nil || got != "" {
		return fmt.Errorf("pending child after direct completion: %q, %v", got, err)
	}
	if err := env.waitForState(ctx, child, waiting); err != nil {
		return err
	}
	var completionID int64
	checkCompletion := func() error {
		events := env.Client.GetWorkflowHistory(ctx, parent.GetID(), parent.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var found int64
		for events.HasNext() {
			event, err := events.Next()
			if err != nil {
				return err
			}
			if event.EventType != enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED {
				continue
			}
			attrs := event.GetChildWorkflowExecutionCompletedEventAttributes()
			if found != 0 || event.EventId <= pending.StartedEventId || attrs.GetInitiatedEventId() != pending.InitiatedEventId || attrs.GetStartedEventId() != pending.StartedEventId || !proto.Equal(attrs.GetWorkflowExecution(), direct.ChildExecution) || !proto.Equal(attrs.GetResult(), result) {
				return fmt.Errorf("unexpected parent completion at %d after %d: %v", event.EventId, found, attrs)
			}
			found = event.EventId
		}
		if found == 0 || (completionID != 0 && found != completionID) {
			return fmt.Errorf("parent completion changed: %d -> %d", completionID, found)
		}
		completionID = found
		return nil
	}
	if err := checkCompletion(); err != nil {
		return err
	}
	if err := reject(func(req *request) { req.CompletionEvent = direct.CompletionEvent }, codes.NotFound, absent); err != nil {
		return err
	}
	if err := checkCompletion(); err != nil {
		return err
	}
	fmt.Printf("owner=%s concurrent RecordChildExecutionCompleted OK+NotFound parent=%s child=%s initiated=%d started=%d completed=%d exact replay before child close\n", os.Getenv("HISTORY_IMPL"), parent.GetRunID(), child.GetRunID(), pending.InitiatedEventId, pending.StartedEventId, completionID)
	if err := env.Client.SignalWorkflow(ctx, child.GetID(), child.GetRunID(), finishSignal, "hello"); err != nil {
		return err
	}
	if err := wantResult(ctx, child, "hello"); err != nil {
		return err
	}
	closeEvents := env.Client.GetWorkflowHistory(ctx, child.GetID(), child.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	if !closeEvents.HasNext() {
		return fmt.Errorf("missing child close")
	}
	base.CompletionEvent, err = closeEvents.Next()
	if err != nil || base.CompletionEvent.GetWorkflowExecutionCompletedEventAttributes() == nil || closeEvents.HasNext() {
		return fmt.Errorf("expected one successful child close: %v", err)
	}
	before, err = readRepair(ctx, ns, parent)
	if err != nil {
		return err
	}
	for phase := range 2 {
		if phase == 1 {
			peers := env.Cluster.PIDs()
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
			current := env.Cluster.PIDs()
			for _, service := range cluster.Services {
				if (current[service] != peers[service]) != (service == "history") {
					return fmt.Errorf("unexpected takeover: %v -> %v", peers, current)
				}
			}
			replacement, err := historyConn(ctx)
			if err != nil {
				return err
			}
			defer replacement.Close()
			history = h.NewHistoryServiceClient(replacement)
		}
		for _, change := range []func(*request){
			func(req *request) { req.CompletionEvent = direct.CompletionEvent },
			nil,
			func(req *request) { req.ParentExecution.RunId = "" },
		} {
			if err := reject(change, codes.NotFound, absent); err != nil {
				return err
			}
		}
		if err := unchanged(before, ""); err != nil {
			return err
		}
		if err := checkCompletion(); err != nil {
			return err
		}
		if err := verifyChildHistory(ctx, env, parent); err != nil {
			return err
		}
		fmt.Printf("phase=%d parent=%s child=%s initiated=%d started=%d retries=3 version=%d next=%d replay=exact,actual,current\n", phase, parent.GetRunID(), child.GetRunID(), pending.InitiatedEventId, pending.StartedEventId, before.version, before.next)
	}
	if err := env.Client.SignalWorkflow(ctx, parent.GetID(), parent.GetRunID(), finishSignal, "close"); err != nil {
		return err
	}
	if err := wantResult(ctx, parent, directResult); err != nil {
		return err
	}
	if err := reject(nil, codes.NotFound, "workflow execution already completed"); err != nil {
		return err
	}
	if err := checkCompletion(); err != nil {
		return err
	}
	return verifyChildHistory(ctx, env, parent)
}
