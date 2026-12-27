package scenarios

import (
	"context"
	"fmt"
	"time"

	activitypb "go.temporal.io/api/activity/v1"
	commonpb "go.temporal.io/api/common/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func (w pausedWorkflow) directActivityAdmin(ctx context.Context, original string) error {
	if err := w.scheduleRetry(ctx); err != nil {
		return err
	}
	if err := w.adminRound(ctx); err != nil {
		return fmt.Errorf("initial History: %w", err)
	}
	if err := w.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 1, true, 30*time.Second, 7); err != nil {
		return fmt.Errorf("Go takeover: %w", err)
	}
	if err := w.resumeAndFail(ctx); err != nil {
		return err
	}
	if err := w.adminRound(ctx); err != nil {
		return fmt.Errorf("Go History: %w", err)
	}
	if err := w.swapHistory(ctx, original); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 1, true, 30*time.Second, 7); err != nil {
		return fmt.Errorf("return takeover: %w", err)
	}
	return w.resumeAndFail(ctx)
}

func (w pausedWorkflow) adminRound(ctx context.Context) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	execution := w.execution(w.runID)
	pause := func(id, requestID string) error {
		_, err := service.PauseActivity(ctx, &history.PauseActivityRequest{NamespaceId: w.namespaceID, FrontendRequest: &ws.PauseActivityRequest{
			Namespace: w.env.Namespace, Execution: execution, Identity: "eval", Reason: "eval", RequestId: requestID,
			Activity: &ws.PauseActivityRequest_Id{Id: id},
		}})
		return err
	}
	reset := func(id string) error {
		_, err := service.ResetActivity(ctx, &history.ResetActivityRequest{NamespaceId: w.namespaceID, FrontendRequest: &ws.ResetActivityRequest{
			Namespace: w.env.Namespace, Execution: execution, KeepPaused: true, Activity: &ws.ResetActivityRequest_Id{Id: id},
		}})
		return err
	}
	update := func(id string) error {
		response, err := service.UpdateActivityOptions(ctx, &history.UpdateActivityOptionsRequest{NamespaceId: w.namespaceID, UpdateRequest: &ws.UpdateActivityOptionsRequest{
			Namespace: w.env.Namespace, Execution: execution, Activity: &ws.UpdateActivityOptionsRequest_Id{Id: id},
			ActivityOptions: &activitypb.ActivityOptions{StartToCloseTimeout: durationpb.New(30 * time.Second), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 7}},
			UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"start_to_close_timeout", "retry_policy.maximum_attempts"}},
		}})
		if err != nil {
			return err
		}
		return wantOptions(response.GetActivityOptions(), 30*time.Second, 7)
	}
	for _, call := range []struct {
		name string
		run  func(string) error
	}{
		{"pause", func(id string) error { return pause(id, "missing") }},
		{"reset", reset}, {"update", update},
		{"unpause", func(id string) error { return w.directUnpause(ctx, service, id) }},
	} {
		err := call.run("missing")
		if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "Can't find pending activity with such ID. Invalid activityID or activity already completed" {
			return fmt.Errorf("%s missing activity: %v", call.name, err)
		}
	}
	if err := w.wantActivity(ctx, 2, false, time.Minute, 5); err != nil {
		return err
	}
	if err := pause("a", "admin"); err != nil {
		return err
	}
	if err := pause("a", "admin"); err != nil {
		return fmt.Errorf("pause replay: %w", err)
	}
	if err := pause("a", "conflict"); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "activity is already paused" {
		return fmt.Errorf("conflicting pause: %v", err)
	}
	if err := w.wantActivity(ctx, 2, true, time.Minute, 5); err != nil {
		return fmt.Errorf("after pause conflict: %w", err)
	}
	if err := update("a"); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 2, true, 30*time.Second, 7); err != nil {
		return err
	}
	if err := reset("a"); err != nil {
		return err
	}
	return w.wantActivity(ctx, 1, true, 30*time.Second, 7)
}

func (w pausedWorkflow) directUnpause(ctx context.Context, service history.HistoryServiceClient, id string) error {
	_, err := service.UnpauseActivity(ctx, &history.UnpauseActivityRequest{NamespaceId: w.namespaceID, FrontendRequest: &ws.UnpauseActivityRequest{
		Namespace: w.env.Namespace, Execution: w.execution(w.runID), Activity: &ws.UnpauseActivityRequest_Id{Id: id},
	}})
	return err
}

func (w pausedWorkflow) resumeAndFail(ctx context.Context) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	response, err := service.UpdateActivityOptions(ctx, &history.UpdateActivityOptionsRequest{NamespaceId: w.namespaceID, UpdateRequest: &ws.UpdateActivityOptionsRequest{
		Namespace: w.env.Namespace, Execution: w.execution(w.runID), RestoreOriginal: true, Activity: &ws.UpdateActivityOptionsRequest_Type{Type: "activity"},
	}})
	if err != nil {
		return err
	}
	if err := wantOptions(response.GetActivityOptions(), time.Minute, 5); err != nil {
		return err
	}
	if err := w.wantActivity(ctx, 1, true, time.Minute, 5); err != nil {
		return fmt.Errorf("restore before unpause: %w", err)
	}
	if err := w.directUnpause(ctx, service, "a"); err != nil {
		return err
	}
	if err := w.failActivity(ctx); err != nil {
		return err
	}
	return w.wantActivity(ctx, 2, false, time.Minute, 5)
}
