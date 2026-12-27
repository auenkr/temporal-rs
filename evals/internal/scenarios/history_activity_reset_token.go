package scenarios

import (
	"bytes"
	"context"
	"fmt"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/common"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryActivityResetToken(original string) Scenario {
	return Scenario{Name: "history_activity_reset_token", Once: true, Run: func(ctx context.Context, env *Env) error {
		conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		api := ws.NewWorkflowServiceClient(conn)
		ns, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		queue := "reset-token-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "reset-token")
		if err != nil {
			return err
		}
		probe := pausedRetry{api: api, pausedWorkflow: pausedWorkflow{
			resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID(),
		}}
		if err := probe.pauseRunning(ctx); err != nil {
			return err
		}
		if err := probe.rejectLate(ctx, "before-reset", probe.token, false); err != nil {
			return err
		}
		if _, err := api.ResetActivity(ctx, &ws.ResetActivityRequest{
			Namespace: env.Namespace, Execution: probe.execution(probe.runID), Identity: "eval", KeepPaused: true,
			Activity: &ws.ResetActivityRequest_Id{Id: "a"},
		}); err != nil {
			return err
		}
		paused, err := probe.persistedActivity(ctx)
		if err != nil {
			return err
		}
		if !paused.GetPaused() || !paused.GetActivityReset() || paused.GetAttempt() != 1 || paused.GetStartedEventId() != common.EmptyEventID {
			return fmt.Errorf("expected paused reset without start: %v", paused)
		}
		if err := probe.rejectLate(ctx, "reset-paused", probe.token, false); err != nil {
			return err
		}
		if err := probe.unpause(ctx, false); err != nil {
			return err
		}
		task, err := probe.pollActivity(ctx)
		if err != nil {
			return err
		}
		fresh := task.GetTaskToken()
		if len(fresh) == 0 || bytes.Equal(fresh, probe.token) || task.GetWorkflowExecution().GetRunId() != probe.runID || task.GetActivityId() != "a" || !proto.Equal(task.GetHeartbeatDetails(), progressPayload("last")) {
			return fmt.Errorf("expected distinct replacement attempt-one token with retained progress")
		}
		for index, owner := range []string{original, cluster.Go, original} {
			if index != 0 {
				if err := probe.swapHistory(ctx, owner); err != nil {
					return err
				}
			}
			if err := probe.compareResetHeartbeat(ctx, fresh, index); err != nil {
				return err
			}
		}
		if _, err := api.RespondActivityTaskCompleted(ctx, &ws.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: fresh, Identity: "eval"}); err != nil {
			return err
		}
		if err := probe.swapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		if err := probe.rejectLate(ctx, "closed-original", probe.token, true); err != nil {
			return err
		}
		if err := probe.rejectLate(ctx, "closed-replacement", fresh, true); err != nil {
			return err
		}
		events, err := probe.history(ctx, probe.runID)
		if err != nil {
			return err
		}
		if len(events) != 8 || events[5].GetActivityTaskStartedEventAttributes().GetAttempt() != 1 || !proto.Equal(events[5].GetEventTime(), task.GetStartedTime()) ||
			events[6].GetActivityTaskCompletedEventAttributes().GetStartedEventId() != 6 || events[7].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("unexpected reset completion history: %v", events)
		}
		return nil
	}}
}

func (probe pausedRetry) compareResetHeartbeat(ctx context.Context, fresh []byte, phase int) error {
	current := fmt.Sprintf("replacement-%d", phase)
	if err := probe.progress(ctx, fresh, current, false); err != nil {
		return err
	}
	before, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if before.GetAttempt() != 1 || before.GetStartedEventId() == common.EmptyEventID || !proto.Equal(before.GetLastHeartbeatDetails(), progressPayload(current)) {
		return fmt.Errorf("missing replacement progress: %v", before)
	}
	old := fmt.Sprintf("original-%d", phase)
	late := probe.progress(ctx, probe.token, old, false)
	after, err := probe.persistedActivity(ctx)
	if err != nil {
		return err
	}
	if late == nil {
		if !proto.Equal(after.GetLastHeartbeatDetails(), progressPayload(old)) || before.GetRequestId() != after.GetRequestId() || !proto.Equal(before.GetStartedTime(), after.GetStartedTime()) {
			return fmt.Errorf("old heartbeat did not update the same replacement start")
		}
	} else if !proto.Equal(status.Convert(late).Proto(), serviceerror.ToStatus(consts.ErrActivityTaskNotFound).Proto()) || !proto.Equal(before, after) {
		return fmt.Errorf("unexpected old heartbeat rejection or state mutation: %v", late)
	}
	fmt.Printf("reset token phase=%d original=%s persisted-original=%t\n", phase, status.Code(late), late == nil)
	return nil
}
