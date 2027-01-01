package main

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	events "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type rawBootstrap struct {
	name, ns string
	run      *common.WorkflowExecution
	want     *events.History
	receiver *restoreCluster
}

func newRawBootstrap(ctx context.Context, source, receiver *restoreCluster, name string) (*rawBootstrap, error) {
	desc, err := source.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return nil, err
	}
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(desc.NamespaceInfo.Id, "gap-bootstrap-")
	start, err := source.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	if _, err := source.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{
		Namespace: name, WorkflowExecution: run, Reason: "LOW bootstrap",
	}); err != nil {
		return nil, err
	}
	want, err := fullLocalHistory(ctx, source.workflow, name, run)
	if err != nil || len(want.GetEvents()) != 3 || want.Events[2].GetWorkflowExecutionTerminatedEventAttributes() == nil {
		return nil, fmt.Errorf("invalid bootstrap source history: %v", err)
	}
	return &rawBootstrap{name, desc.NamespaceInfo.Id, run, want, receiver}, nil
}

func (b *rawBootstrap) rows(ctx context.Context) (string, error) {
	id := uuid.MustParse(b.run.RunId)
	return (&workerCluster{restoreCluster: b.receiver}).sql(ctx, fmt.Sprintf(`SELECT
 (SELECT count(*) FROM executions WHERE run_id=decode('%[1]x','hex')),
 (SELECT count(*) FROM current_executions WHERE run_id=decode('%[1]x','hex')),
 (SELECT count(*) FROM executions WHERE run_id=decode('%[1]x','hex') AND shard_id=1 AND next_event_id=4)`, id[:]))
}

func (b *rawBootstrap) absent(ctx context.Context) error {
	rows, err := b.rows(ctx)
	if err != nil || rows != "0|0|0" {
		return fmt.Errorf("bootstrap receiver already populated %q: %v", rows, err)
	}
	fmt.Printf("bootstrap absent run=%s rows=%s before LOW release\n", b.run.RunId, rows)
	return nil
}

func (b *rawBootstrap) verify(ctx context.Context, captured *[]byte) error {
	ctx = metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := hs.NewHistoryServiceClient(conn)
	request := new(hs.ReplicateWorkflowStateRequest)
	if captured == nil || proto.Unmarshal(*captured, request) != nil || request.NamespaceId != b.ns || request.GetWorkflowState().GetExecutionState().GetRunId() != b.run.RunId {
		return fmt.Errorf("missing captured LOW bootstrap snapshot")
	}
	for replay := 0; replay <= 2; replay++ {
		if replay > 0 {
			if _, err := client.ReplicateWorkflowState(ctx, request); err != nil {
				return fmt.Errorf("duplicate LOW snapshot %d: %w", replay, err)
			}
		}
		rows, err := b.rows(ctx)
		if err != nil || rows != "1|1|1" {
			return fmt.Errorf("bootstrap receiver rows %q: %v", rows, err)
		}
		got, err := fullLocalHistory(ctx, b.receiver.workflow, b.name, b.run)
		if err != nil || !proto.Equal(got, b.want) {
			return fmt.Errorf("bootstrap history mismatch after %d duplicates: %v", replay, err)
		}
		state, err := client.GetMutableState(ctx, &hs.GetMutableStateRequest{NamespaceId: b.ns, Execution: b.run})
		branches := state.GetVersionHistories().GetHistories()
		if err != nil || !proto.Equal(state.GetExecution(), b.run) || state.NextEventId != 4 || state.WorkflowState != enums.WORKFLOW_EXECUTION_STATE_COMPLETED || state.WorkflowStatus != api.WORKFLOW_EXECUTION_STATUS_TERMINATED || len(branches) != 1 || len(branches[0].Items) != 1 || branches[0].Items[0].EventId != 3 || branches[0].Items[0].Version != b.want.Events[2].Version {
			return fmt.Errorf("bootstrap mutable state mismatch after %d duplicates: %v %v", replay, state, err)
		}
		fmt.Printf("bootstrap exact run=%s rows=%s events=3 next=4 terminated=true duplicates=%d\n", b.run.RunId, rows, replay)
	}
	return nil
}
