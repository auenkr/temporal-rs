package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryReplicateState = Scenario{Name: "history_replicate_state", Once: true, Run: historyReplicateState}

func historyReplicateState(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	description, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := description.NamespaceInfo.Id
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	run, err := env.start(ctx, waitWorkflow)
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	read := func() (*persistence.WorkflowMutableState, error) {
		response, err := history.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{NamespaceId: ns, Execution: execution})
		if err != nil || response.GetDatabaseMutableState().GetExecutionInfo() == nil {
			return nil, fmt.Errorf("read persisted state: %v", err)
		}
		return response.DatabaseMutableState, nil
	}
	send := func(state *persistence.WorkflowMutableState, code codes.Code, message string) error {
		_, err := history.ReplicateWorkflowState(ctx, &historyservice.ReplicateWorkflowStateRequest{WorkflowState: state, RemoteCluster: "fixture", NamespaceId: ns})
		if status.Code(err) != code || (err != nil && status.Convert(err).Message() != message) {
			return fmt.Errorf("want %s %q got %v", code, message, err)
		}
		if code == codes.Aborted {
			histories := state.ExecutionInfo.VersionHistories
			items := histories.Histories[histories.CurrentVersionHistoryIndex].Items
			last := items[len(items)-1]
			want := &details.RetryReplicationFailure{NamespaceId: ns, WorkflowId: run.GetID(), RunId: run.GetRunID(), StartEventId: last.EventId - 1, StartEventVersion: last.Version}
			got := status.Convert(err).Details()
			if len(got) != 1 {
				return fmt.Errorf("retry details %v want %v", got, want)
			}
			retry, ok := got[0].(*details.RetryReplicationFailure)
			if !ok || !proto.Equal(retry, want) {
				return fmt.Errorf("retry details %v want %v", got, want)
			}
		}
		return nil
	}
	running, err := read()
	if err != nil {
		return err
	}
	if err := send(running, codes.Internal, "Replicate non completed workflow state is not supported."); err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "end"); err != nil {
		return err
	}
	if err := wantResult(ctx, run, "end"); err != nil {
		return err
	}
	closed, err := read()
	if err != nil {
		return err
	}
	legacy := proto.Clone(closed).(*persistence.WorkflowMutableState)
	legacy.ExecutionInfo.TransitionHistory = nil
	legacy.ExecutionInfo.TaskQueue = "must-not-apply"
	missing := proto.Clone(legacy).(*persistence.WorkflowMutableState)
	missing.ExecutionState.RunId = uuid.NewString()
	for range 2 {
		if err := send(missing, codes.Internal, "Unknown cluster name: fixture with given cluster information map: {false 0    0 map[] false 0}."); err != nil {
			return err
		}
		_, err := history.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: missing.ExecutionState.RunId}})
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("unexpected missing-run read: %v", err)
		}
	}
	histories := legacy.ExecutionInfo.VersionHistories
	branch := histories.Histories[histories.CurrentVersionHistoryIndex]
	last := branch.Items[len(branch.Items)-1]
	invalid := proto.Clone(legacy).(*persistence.WorkflowMutableState)
	invalid.ExecutionState.RunId = "bad"
	if err := send(invalid, codes.InvalidArgument, "RunId is not valid UUID."); err != nil {
		return err
	}
	invalid = proto.Clone(legacy).(*persistence.WorkflowMutableState)
	invalid.ExecutionInfo.VersionHistories.CurrentVersionHistoryIndex = -1
	if err := send(invalid, codes.Internal, "version histories index is out of range."); err != nil {
		return err
	}
	invalid.ExecutionInfo.VersionHistories.CurrentVersionHistoryIndex = histories.CurrentVersionHistoryIndex
	invalid.ExecutionInfo.VersionHistories.Histories[histories.CurrentVersionHistoryIndex].Items = nil
	if err := send(invalid, codes.Internal, "version history is empty."); err != nil {
		return err
	}
	for range 2 {
		last.EventId++
		if err := send(legacy, codes.Aborted, "Failed to sync workflow state due to version history mismatch"); err != nil {
			return err
		}
		last.EventId--
		if err := send(legacy, codes.OK, ""); err != nil {
			return err
		}
	}
	before, err := read()
	if err != nil || before.ExecutionInfo.TaskQueue != closed.ExecutionInfo.TaskQueue {
		return fmt.Errorf("legacy changed state: %v", err)
	}
	snapshot := proto.Clone(closed).(*persistence.WorkflowMutableState)
	other, err := env.start(ctx, waitWorkflow)
	if err != nil {
		return err
	}
	otherRequest := &historyservice.DescribeMutableStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: other.GetID(), RunId: other.GetRunID()}}
	if err := env.waitForState(ctx, other, waiting); err != nil {
		return err
	}
	untouched, err := history.DescribeMutableState(ctx, otherRequest)
	if err != nil {
		return err
	}
	info := snapshot.ExecutionInfo
	if len(info.TransitionHistory) == 0 {
		info.TransitionHistory = []*persistence.VersionedTransition{{NamespaceFailoverVersion: last.Version, TransitionCount: 1}}
	}
	info.TransitionHistory[len(info.TransitionHistory)-1].TransitionCount++
	info.TaskQueue = "replicated-closed-queue"
	for range 2 {
		if err := send(snapshot, codes.OK, ""); err != nil {
			return err
		}
		after, err := read()
		if err != nil {
			return err
		}
		fmt.Printf("persisted queue=%s transitions=%v next=%d\n", after.ExecutionInfo.TaskQueue, after.ExecutionInfo.TransitionHistory, after.NextEventId)
		if after.ExecutionInfo.TaskQueue != info.TaskQueue || after.NextEventId != closed.NextEventId || !proto.Equal(after.ExecutionInfo.VersionHistories, closed.ExecutionInfo.VersionHistories) || !proto.Equal(after.ExecutionState, closed.ExecutionState) || !proto.Equal(after.ChasmNodes[""], closed.ChasmNodes[""]) {
			return fmt.Errorf("snapshot did not preserve local history and closed state")
		}
	}
	stale := proto.Clone(snapshot).(*persistence.WorkflowMutableState)
	stale.ExecutionInfo.TaskQueue = "must-not-replace-newer-state"
	stale.ExecutionInfo.TransitionHistory[len(info.TransitionHistory)-1].TransitionCount--
	for range 2 {
		_, err := history.ReplicateWorkflowState(ctx, &historyservice.ReplicateWorkflowStateRequest{WorkflowState: stale, RemoteCluster: "fixture", NamespaceId: ns})
		message := fmt.Sprintf("apply snapshot encountered stale snapshot. local transition history: %v, source transition history: %v", info.TransitionHistory, stale.ExecutionInfo.TransitionHistory)
		if status.Code(err) != codes.Aborted || status.Convert(err).Message() != message || len(status.Convert(err).Details()) != 1 {
			return fmt.Errorf("expected stale %q got %v", message, err)
		}
		failure, ok := status.Convert(err).Details()[0].(*details.SyncStateFailure)
		want := &details.SyncStateFailure{NamespaceId: ns, WorkflowId: run.GetID(), RunId: run.GetRunID(), ArchetypeId: chasm.WorkflowArchetypeID, VersionHistories: histories, VersionedTransition: info.TransitionHistory[len(info.TransitionHistory)-1]}
		if !ok || !proto.Equal(failure, want) {
			return fmt.Errorf("stale detail %v want %v", failure, want)
		}
	}
	final, err := read()
	if err != nil || final.ExecutionInfo.TaskQueue != info.TaskQueue {
		return fmt.Errorf("stale snapshot changed state: %v", err)
	}
	otherAfter, err := history.DescribeMutableState(ctx, otherRequest)
	if err != nil || !proto.Equal(untouched.DatabaseMutableState, otherAfter.GetDatabaseMutableState()) {
		return fmt.Errorf("unrelated workflow changed: %v", err)
	}
	return nil
}
