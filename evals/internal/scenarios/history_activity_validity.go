package scenarios

import (
	"context"
	"fmt"

	ws "go.temporal.io/api/workflowservice/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func ActivityValidity(original string) Scenario {
	return pauseScenario("history_activity_validity", original)
}

func (w pausedWorkflow) activityValidity(ctx context.Context, original string) error {
	if err := w.scheduleRetry(ctx); err != nil {
		return err
	}
	var scheduled int64
	var stamp int32
	check := func(stage string, pending, started, paused, closed, takeover bool) error {
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		service := history.NewHistoryServiceClient(conn)
		if !closed {
			state, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: w.namespaceID, Execution: w.execution(w.runID)})
			if err != nil {
				return fmt.Errorf("%s: %w", stage, err)
			}
			infos := state.GetDatabaseMutableState().GetActivityInfos()
			if len(infos) > 1 || (len(infos) == 1) != pending {
				return fmt.Errorf("%s: unexpected activity count %d", stage, len(infos))
			}
			for id, info := range infos {
				if id <= 0 || (scheduled != 0 && scheduled != id) || info.GetActivityId() != "a" ||
					(info.GetStartedEventId() != 0) != started || info.GetPaused() != paused || (takeover && stamp != info.GetStamp()) {
					return fmt.Errorf("%s: unexpected persisted activity %d: %v", stage, id, info)
				}
				scheduled, stamp = id, info.GetStamp()
			}
		}
		for _, probe := range []struct {
			id    int64
			stamp int32
			want  bool
		}{
			{scheduled, stamp + 1, false},
			{scheduled - 1, stamp, false},
			{scheduled, stamp, pending && !started},
		} {
			response, err := service.IsActivityTaskValid(ctx, &history.IsActivityTaskValidRequest{
				NamespaceId: w.namespaceID, Execution: w.execution(w.runID), ScheduledEventId: probe.id, Stamp: probe.stamp,
			})
			if closed {
				if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "workflow execution already completed" {
					return fmt.Errorf("%s: expected workflow completed, got %v, %v", stage, response, err)
				}
			} else if err != nil || response == nil || response.GetIsValid() != probe.want {
				return fmt.Errorf("%s: probe %+v got %v, %v", stage, probe, response, err)
			}
			fmt.Printf("activity validity stage=%s id=%d stamp=%d valid=%t code=%s\n", stage, probe.id, probe.stamp, response.GetIsValid(), status.Code(err))
		}
		return nil
	}
	if err := check("retry", true, false, false, false, false); err != nil {
		return err
	}
	if err := w.adminRound(ctx); err != nil {
		return err
	}
	if err := check("paused-reset", true, false, true, false, false); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := check("paused-go", true, false, true, false, true); err != nil {
		return err
	}
	service := w.env.Client.WorkflowService()
	if _, err := service.UnpauseActivity(ctx, &ws.UnpauseActivityRequest{
		Namespace: w.env.Namespace, Execution: w.execution(w.runID), Activity: &ws.UnpauseActivityRequest_Id{Id: "a"},
	}); err != nil {
		return err
	}
	if err := check("resumed", true, false, false, false, false); err != nil {
		return err
	}
	task, err := w.pollActivity(ctx)
	if err != nil {
		return err
	}
	if err := check("started", true, true, false, false, false); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, original); err != nil {
		return err
	}
	if err := check("started-return", true, true, false, false, true); err != nil {
		return err
	}
	if _, err := service.RespondActivityTaskCompleted(ctx, &ws.RespondActivityTaskCompletedRequest{
		Namespace: w.env.Namespace, Identity: "eval", TaskToken: task.GetTaskToken(),
	}); err != nil {
		return err
	}
	if err := check("completed", false, false, false, false, false); err != nil {
		return err
	}
	if err := w.env.Client.TerminateWorkflow(ctx, w.id, w.runID, "validity"); err != nil {
		return err
	}
	if err := check("closed", false, false, false, true, false); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	return check("closed-go", false, false, false, true, true)
}
