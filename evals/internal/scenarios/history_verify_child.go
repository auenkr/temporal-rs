package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	h "go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryVerifyChild = Scenario{Name: "history_verify_child", Once: true, Run: historyVerifyChild}

func verificationParent(ctx workflow.Context, childID string) (string, error) {
	phase := "starting"
	if err := workflow.SetQueryHandler(ctx, stateQuery, func() (string, error) { return phase, nil }); err != nil {
		return "", err
	}
	child := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: childID}), waitWorkflow)
	var started workflow.Execution
	if err := child.GetChildWorkflowExecution().Get(ctx, &started); err != nil {
		return "", err
	}
	phase = "pending"
	var result string
	if err := child.Get(ctx, &result); err != nil {
		return "", err
	}
	phase = "recorded"
	workflow.GetSignalChannel(ctx, finishSignal).Receive(ctx, nil)
	return result, nil
}

func historyVerifyChild(ctx context.Context, env *Env) error {
	return historyChildFixture(ctx, env, nil)
}

func historyChildFixture(ctx context.Context, env *Env, race *childCloseProbe) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	description, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := description.GetNamespaceInfo().GetId()
	id := "verify-parent-" + uuid.NewString()
	childID := id + "-child"
	pool := worker.New(env.Client, id, worker.Options{})
	pool.RegisterWorkflow(verificationParent)
	pool.RegisterWorkflow(waitWorkflow)
	if err := pool.Start(); err != nil {
		return err
	}
	defer pool.Stop()
	parent, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowRunTimeout: 5 * time.Minute}, verificationParent, childID)
	if err != nil {
		return err
	}
	if err := env.waitForState(ctx, parent, "pending"); err != nil {
		return err
	}
	childRow := func() (string, error) {
		return repairRows(ctx, ns, parent, `SELECT encode(data,'hex') FROM child_execution_info_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);`)
	}
	raw, err := childRow()
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(raw)
	if err != nil {
		return err
	}
	var pending persistencepb.ChildExecutionInfo
	if err := proto.Unmarshal(data, &pending); err != nil || pending.StartedWorkflowId != childID || pending.StartedRunId == "" || pending.InitiatedEventId <= 0 || pending.StartedEventId <= pending.InitiatedEventId {
		return fmt.Errorf("invalid persisted child %v: %v", &pending, err)
	}
	child := env.Client.GetWorkflow(ctx, childID, pending.StartedRunId)
	if err := env.waitForState(ctx, child, waiting); err != nil {
		return err
	}
	storedChild, err := readRepair(ctx, ns, child)
	if err != nil || storedChild.info.ParentWorkflowId != id || storedChild.info.ParentRunId != parent.GetRunID() || storedChild.info.ParentInitiatedId != pending.InitiatedEventId {
		return fmt.Errorf("child SQL row does not link to parent initiation %d: %v", pending.InitiatedEventId, err)
	}
	handoff := os.Getenv("EVALS_SCENARIO") == "history_handoff"
	if !handoff {
		ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	}
	if race != nil {
		return race.run(ctx, env, ns, parent, child, &pending, storedChild.info)
	}
	if os.Getenv("EVALS_SCENARIO") == historyRecordChildName {
		return recordChildRetries(ctx, env, ns, parent, child, &pending, storedChild.info, childRow)
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := h.NewHistoryServiceClient(conn)
	request := &h.VerifyChildExecutionCompletionRecordedRequest{
		NamespaceId: ns, ParentExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: parent.GetRunID()},
		ChildExecution:    &commonpb.WorkflowExecution{WorkflowId: childID, RunId: pending.StartedRunId},
		ParentInitiatedId: pending.InitiatedEventId, ParentInitiatedVersion: pending.Version,
	}
	check := func(change func(*h.VerifyChildExecutionCompletionRecordedRequest), code codes.Code, message string) error {
		input := proto.Clone(request).(*h.VerifyChildExecutionCompletionRecordedRequest)
		if change != nil {
			change(input)
		}
		response, callErr := history.VerifyChildExecutionCompletionRecorded(ctx, input)
		if status.Code(callErr) != code || message != "" && status.Convert(callErr).Message() != message {
			return fmt.Errorf("verify %v expected %s %q, got %v", input, code, message, callErr)
		}
		if code == codes.OK {
			if !proto.Equal(response, &h.VerifyChildExecutionCompletionRecordedResponse{}) {
				return fmt.Errorf("unexpected success payload %v", response)
			}
			return nil
		}
		typed := serviceerror.FromStatus(status.Convert(callErr))
		if _, ok := typed.(*serviceerror.WorkflowNotReady); code == codes.FailedPrecondition && !ok {
			return fmt.Errorf("expected WorkflowNotReady, got %T", typed)
		}
		if _, ok := typed.(*serviceerror.NotFound); code == codes.NotFound && !ok {
			return fmt.Errorf("expected NotFound, got %T", typed)
		}
		return nil
	}
	type input = h.VerifyChildExecutionCompletionRecordedRequest
	const notReady = "Workflow state is not ready to handle the request."
	const absent = "Pending child execution not found."
	future := func(req *input) { req.ParentInitiatedId = 1 << 50; req.ParentInitiatedVersion = 0 }
	current := func(req *input) { req.ParentExecution.RunId = "" }
	before, err := readRepair(ctx, ns, parent)
	if err != nil {
		return err
	}
	// Missing-run messages contain per-fixture IDs. The dedicated scenario
	// checks their typed status outside the exact-message paired inventory.
	if !handoff {
		if err := check(func(req *input) { req.ParentExecution.RunId = uuid.NewString() }, codes.NotFound, ""); err != nil {
			return err
		}
	}
	for _, test := range []struct {
		change func(*input)
		code   codes.Code
		text   string
	}{
		{func(req *input) { req.NamespaceId = ""; req.ParentExecution = nil }, codes.InvalidArgument, "Namespace not set on request."},
		{func(req *input) { req.ParentExecution = nil }, codes.InvalidArgument, "WorkflowExecution not set on request."},
		{func(req *input) { req.NamespaceId = "bad" }, codes.InvalidArgument, "Invalid namespace UUID."},
		{nil, codes.FailedPrecondition, notReady},
		{current, codes.FailedPrecondition, notReady},
		{func(req *input) { req.ChildExecution.RunId = uuid.NewString() }, codes.FailedPrecondition, notReady},
		{func(req *input) { req.ChildExecution.WorkflowId = "wrong-child" }, codes.NotFound, absent},
		{func(req *input) { req.ChildExecution = nil }, codes.NotFound, absent},
		{future, codes.FailedPrecondition, notReady},
	} {
		if err := check(test.change, test.code, test.text); err != nil {
			return err
		}
	}
	unchanged := func(prior repairRow, want string) error {
		after, err := readRepair(ctx, ns, parent)
		if err != nil || prior.version != after.version || prior.next != after.next || !proto.Equal(prior.info, after.info) {
			return fmt.Errorf("verification mutated parent: %v", err)
		}
		if got, err := childRow(); err != nil || got != want {
			return fmt.Errorf("unexpected child map after verification: %v", err)
		}
		return nil
	}
	if err := unchanged(before, raw); err != nil {
		return err
	}
	want := "hello"
	var direct *h.RecordChildExecutionCompletedRequest
	if handoff {
		want = "direct-completion"
		result, err := converter.GetDefaultDataConverter().ToPayloads(want)
		if err != nil {
			return err
		}
		direct = &h.RecordChildExecutionCompletedRequest{
			NamespaceId: ns, ParentExecution: request.ParentExecution, ChildExecution: request.ChildExecution,
			ParentInitiatedId: storedChild.info.ParentInitiatedId, ParentInitiatedVersion: storedChild.info.ParentInitiatedVersion,
			ChildFirstExecutionRunId: child.GetRunID(), Clock: storedChild.info.ParentClock,
			CompletionEvent: &historypb.HistoryEvent{
				EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
				Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
					WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{Result: result},
				},
			},
		}
		response, err := history.RecordChildExecutionCompleted(ctx, direct)
		if err != nil || !proto.Equal(response, &h.RecordChildExecutionCompletedResponse{}) {
			return fmt.Errorf("direct child completion: %v, %v", response, err)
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
		before, err = readRepair(ctx, ns, parent)
		if err != nil {
			return err
		}
	}
	if err := env.Client.SignalWorkflow(ctx, childID, pending.StartedRunId, finishSignal, "hello"); err != nil {
		return err
	}
	if err := env.waitForState(ctx, parent, "recorded"); err != nil {
		return err
	}
	if handoff {
		if err := wantResult(ctx, child, "hello"); err != nil {
			return err
		}
		_, err := history.RecordChildExecutionCompleted(ctx, direct)
		if status.Code(err) != codes.NotFound || status.Convert(err).Message() != absent {
			return fmt.Errorf("duplicate direct child completion: %v", err)
		}
		if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.NotFound); !ok {
			return fmt.Errorf("expected typed NotFound: %v", err)
		}
	} else {
		before, err = readRepair(ctx, ns, parent)
		if err != nil {
			return err
		}
	}
	if err := unchanged(before, ""); err != nil {
		return err
	}
	if err := check(future, codes.FailedPrecondition, notReady); err != nil {
		return err
	}
	if err := check(func(req *input) { req.ParentInitiatedVersion = 1 << 50 }, codes.FailedPrecondition, notReady); err != nil {
		return err
	}
	for _, lookup := range []func(*input){nil, current, nil} {
		if err := check(lookup, codes.OK, ""); err != nil {
			return err
		}
	}
	if err := unchanged(before, ""); err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, id, parent.GetRunID(), finishSignal, "close"); err != nil {
		return err
	}
	if err := wantResult(ctx, parent, want); err != nil {
		return err
	}
	if err := check(future, codes.OK, ""); err != nil {
		return err
	}
	fmt.Printf("parent=%s child=%s initiated=%d started=%d pending -> recorded -> closed\n", parent.GetRunID(), pending.StartedRunId, pending.InitiatedEventId, pending.StartedEventId)
	return verifyChildHistory(ctx, env, parent)
}
