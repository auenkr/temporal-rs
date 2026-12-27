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
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func verifyDelayedRebuild(ctx context.Context, env *Env, ns string) error {
	id := uuid.NewString()
	const delay = 90 * time.Second
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, StartDelay: delay, WorkflowRunTimeout: time.Hour}, completeWorkflow, id)
	if err != nil {
		return err
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}
	probe := resetWorkflow{env: env, namespaceID: ns, id: id, queue: id}
	initial, err := readRepair(ctx, ns, run)
	if err != nil || initial.next != 2 || initial.info.WorkflowTaskScheduledEventId != 0 || initial.info.ExecutionTime == nil {
		return fmt.Errorf("expected delayed start next=2: %v", err)
	}
	var history hs.HistoryServiceClient
	check := func(stage string, expected repairRow, ready bool) error {
		for _, target := range []*commonpb.WorkflowExecution{execution, {WorkflowId: id}} {
			response, err := history.VerifyFirstWorkflowTaskScheduled(ctx, &hs.VerifyFirstWorkflowTaskScheduledRequest{NamespaceId: ns, WorkflowExecution: target})
			if ready {
				if err != nil || !proto.Equal(response, &hs.VerifyFirstWorkflowTaskScheduledResponse{}) {
					return fmt.Errorf("%s expected OK: %v", stage, err)
				}
			} else if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "Workflow state is not ready to handle the request." {
				return fmt.Errorf("%s expected WorkflowNotReady: %v", stage, err)
			} else if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.WorkflowNotReady); !ok {
				return fmt.Errorf("%s missing WorkflowNotReady detail: %v", stage, err)
			}
		}
		row, err := readRepair(ctx, ns, run)
		if err != nil || row.version != expected.version || row.next != expected.next || !proto.Equal(row.info, expected.info) {
			return fmt.Errorf("%s unexpected persisted change version=%d next=%d: %v", stage, row.version, row.next, err)
		}
		fmt.Printf("delayed rebuild stage=%s run=%s version=%d next=%d ready=%t\n", stage, run.GetRunID(), row.version, row.next, ready)
		return nil
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history = hs.NewHistoryServiceClient(conn)
	if err := check("initial", initial, false); err != nil {
		return err
	}
	if _, err := history.RebuildMutableState(ctx, &hs.RebuildMutableStateRequest{NamespaceId: ns, Execution: execution}); err != nil {
		return err
	}
	rebuilt, err := readRepair(ctx, ns, run)
	if err != nil || rebuilt.version != initial.version+1 || rebuilt.next != 2 || rebuilt.info.WorkflowTaskScheduledEventId != 0 || rebuilt.info.MutableStateRebuildTime == nil || !proto.Equal(initial.info.ExecutionTime, rebuilt.info.ExecutionTime) || !proto.Equal(initial.info.VersionHistories, rebuilt.info.VersionHistories) {
		return fmt.Errorf("rebuild lost delayed state version=%d next=%d: %v", rebuilt.version, rebuilt.next, err)
	}
	if err := check("rebuilt", rebuilt, false); err != nil {
		return err
	}
	before := env.Cluster.PIDs()
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	after := env.Cluster.PIDs()
	for _, service := range cluster.Services {
		if (before[service] != after[service]) != (service == "history") {
			return fmt.Errorf("unexpected takeover %v -> %v", before, after)
		}
	}
	replacement, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer replacement.Close()
	history = hs.NewHistoryServiceClient(replacement)
	if err := check("go-takeover", rebuilt, false); err != nil {
		return err
	}
	for {
		row, err := readRepair(ctx, ns, run)
		if err != nil {
			return err
		}
		if row.next != 2 {
			if row.next != 3 || row.info.WorkflowTaskScheduledEventId != 2 || row.info.WorkflowTaskStartedEventId != 0 {
				return fmt.Errorf("unexpected timer result next=%d scheduled=%d", row.next, row.info.WorkflowTaskScheduledEventId)
			}
			if err := check("timer-fired", row, true); err != nil {
				return err
			}
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	if err := probe.completeTask(ctx, run.GetRunID(), true); err != nil {
		return err
	}
	events, err := probe.history(ctx, run.GetRunID())
	if err != nil || len(events) != 5 || events[0].GetWorkflowExecutionStartedEventAttributes().GetFirstWorkflowTaskBackoff().AsDuration() != delay || events[1].GetWorkflowTaskScheduledEventAttributes().GetAttempt() != 1 || events[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 || events[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 || events[3].GetWorkflowTaskCompletedEventAttributes().GetScheduledEventId() != 2 || events[4].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 4 {
		return fmt.Errorf("expected one delayed task and linked completion: %v %v", events, err)
	}
	return nil
}
