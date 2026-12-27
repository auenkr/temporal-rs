package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryActivityBulk = Scenario{Name: "history_activity_bulk", Once: true, Run: runActivityBulk}

type bulkActivities struct {
	pausedWorkflow
	requestID string
}

type bulkState map[string]*persistence.ActivityInfo

func runActivityBulk(ctx context.Context, env *Env) error {
	api := env.Client.WorkflowService()
	ns, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var probes [2]bulkActivities
	var snapshots [2]bulkState
	for index := range probes {
		workflow := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "bulk-" + uuid.NewString()}
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflow.id, TaskQueue: workflow.queue}, "bulk")
		if err != nil {
			return err
		}
		probe := bulkActivities{pausedWorkflow{workflow, run.GetRunID()}, uuid.NewString()}
		probes[index] = probe
		if err := probe.schedule(ctx); err != nil {
			return err
		}
		before, err := probe.snapshot(ctx, "a", [3]int32{2, 2, 2})
		if err != nil {
			return err
		}
		conflict := serviceerror.ToStatus(probe.pauseType(ctx, "pair", uuid.NewString()))
		if conflict.Code() != codes.FailedPrecondition || conflict.Message() != "activity is already paused" {
			return fmt.Errorf("expected type conflict, got %s: %q", conflict.Code(), conflict.Message())
		}
		if err := probe.verify(ctx, before, "a", [3]int32{2, 2, 2}); err != nil {
			return fmt.Errorf("conflict rollback: %w", err)
		}
		missing := serviceerror.ToStatus(probe.pauseType(ctx, "absent", uuid.NewString()))
		if missing.Code() != codes.NotFound || missing.Message() != consts.ErrActivityNotFound.Error() {
			return fmt.Errorf("expected missing type, got %s: %q", missing.Code(), missing.Message())
		}
		if err := probe.verify(ctx, before, "a", [3]int32{2, 2, 2}); err != nil {
			return fmt.Errorf("unmatched type: %w", err)
		}
		snapshots[index] = before
		fmt.Printf("bulk activity case=%d conflict=FailedPrecondition missing=NotFound unchanged=true\n", index)
	}
	probe := probes[1]
	if err := probe.pauseType(ctx, "pair", probe.requestID); err != nil {
		return err
	}
	paired, err := probe.snapshot(ctx, "ab", [3]int32{2, 2, 2})
	if err != nil {
		return err
	}
	if !proto.Equal(paired["a"], snapshots[1]["a"]) || !proto.Equal(paired["c"], snapshots[1]["c"]) {
		return fmt.Errorf("type pause changed prior pause or unrelated sibling")
	}
	if err := probe.pauseType(ctx, "pair", probe.requestID); err != nil {
		return err
	}
	if err := probe.verify(ctx, paired, "ab", [3]int32{2, 2, 2}); err != nil {
		return fmt.Errorf("type replay: %w", err)
	}
	fmt.Println("bulk activity replay=OK paused=a,b sibling=unchanged")
	if _, err := api.UnpauseActivity(ctx, &ws.UnpauseActivityRequest{
		Namespace: env.Namespace, Execution: probe.execution(probe.runID), Identity: "bulk", ResetAttempts: true,
		Activity: &ws.UnpauseActivityRequest_UnpauseAll{UnpauseAll: true},
	}); err != nil {
		return err
	}
	resumed, err := probe.snapshot(ctx, "", [3]int32{1, 1, 2})
	if err != nil {
		return err
	}
	if !proto.Equal(resumed["c"], paired["c"]) {
		return fmt.Errorf("unpause all changed unpaused sibling")
	}
	fmt.Println("bulk activity unpause-all=OK attempts=1,1,2 sibling=unchanged")
	if _, err := api.ResetActivity(ctx, &ws.ResetActivityRequest{
		Namespace: env.Namespace, Execution: probe.execution(probe.runID), Identity: "bulk",
		Activity: &ws.ResetActivityRequest_MatchAll{MatchAll: true},
	}); err != nil {
		return err
	}
	snapshots[1], err = probe.snapshot(ctx, "", [3]int32{1, 1, 1})
	if err != nil {
		return err
	}
	for id, previous := range resumed {
		if snapshots[1][id].GetStamp() != previous.GetStamp()+1 {
			return fmt.Errorf("reset all did not advance %s stamp once", id)
		}
	}
	fmt.Println("bulk activity reset-all=OK attempts=1,1,1 stamps=advanced")
	if err := probe.swapHistory(ctx, "go"); err != nil {
		return err
	}
	if err := probes[0].verify(ctx, snapshots[0], "a", [3]int32{2, 2, 2}); err != nil {
		return fmt.Errorf("rollback after takeover: %w", err)
	}
	fmt.Println("bulk activity takeover=go rollback=preserved")
	if err := probe.verify(ctx, snapshots[1], "", [3]int32{1, 1, 1}); err != nil {
		return fmt.Errorf("reset after takeover: %w", err)
	}
	fmt.Println("bulk activity takeover=go reset-all=preserved")
	return nil
}

func (probe bulkActivities) schedule(ctx context.Context) error {
	var commands []*commandpb.Command
	for index, name := range []string{"pair", "pair", "other"} {
		schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId: []string{"a", "b", "c"}[index], ActivityType: &commonpb.ActivityType{Name: name}, TaskQueue: &taskqueuepb.TaskQueue{Name: probe.queue},
			StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 5},
		}
		commands = append(commands, &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
		})
	}
	if err := probe.sendCommands(ctx, probe.runID, commands...); err != nil {
		return err
	}
	for range commands {
		if err := probe.failActivity(ctx); err != nil {
			return err
		}
	}
	_, err := probe.env.Client.WorkflowService().PauseActivity(ctx, &ws.PauseActivityRequest{
		Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "bulk", Reason: "seed", RequestId: probe.requestID,
		Activity: &ws.PauseActivityRequest_Id{Id: "a"},
	})
	return err
}

func (probe bulkActivities) pauseType(ctx context.Context, name, requestID string) error {
	_, err := probe.env.Client.WorkflowService().PauseActivity(ctx, &ws.PauseActivityRequest{
		Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "bulk", Reason: "group", RequestId: requestID,
		Activity: &ws.PauseActivityRequest_Type{Type: name},
	})
	return err
}

func (probe bulkActivities) verify(ctx context.Context, expected bulkState, paused string, attempts [3]int32) error {
	actual, err := probe.snapshot(ctx, paused, attempts)
	if err != nil {
		return err
	}
	for id, info := range expected {
		if !proto.Equal(actual[id], info) {
			return fmt.Errorf("activity %s changed: before=%v after=%v", id, info, actual[id])
		}
	}
	return nil
}

func (probe bulkActivities) snapshot(ctx context.Context, paused string, attempts [3]int32) (bulkState, error) {
	description, err := probe.env.Client.DescribeWorkflowExecution(ctx, probe.id, probe.runID)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	response, err := history.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &history.DescribeMutableStateRequest{
		NamespaceId: probe.namespaceID, Execution: probe.execution(probe.runID),
	})
	if err != nil {
		return nil, err
	}
	state := make(bulkState)
	for _, info := range response.GetDatabaseMutableState().GetActivityInfos() {
		state[info.GetActivityId()] = info
	}
	if len(state) != 3 || len(description.GetPendingActivities()) != 3 {
		return nil, fmt.Errorf("expected three pending activities: %v", state)
	}
	for index, id := range []string{"a", "b", "c"} {
		wantPaused := strings.Contains(paused, id)
		info := state[id]
		if info.GetAttempt() != attempts[index] || info.GetPaused() != wantPaused || info.GetStartedEventId() != common.EmptyEventID ||
			(info.GetPauseInfo() != nil) != wantPaused || (wantPaused && info.GetPauseInfo().GetRequestId() != probe.requestID) {
			return nil, fmt.Errorf("unexpected stored activity %s: %v", id, info)
		}
		found := false
		for _, pending := range description.GetPendingActivities() {
			if pending.GetActivityId() != id {
				continue
			}
			found = true
			if pending.GetAttempt() != attempts[index] || pending.GetPaused() != wantPaused || (pending.GetPauseInfo() != nil) != wantPaused {
				return nil, fmt.Errorf("unexpected public activity %s: %v", id, pending)
			}
		}
		if !found {
			return nil, fmt.Errorf("missing public activity %s", id)
		}
	}
	return state, nil
}
