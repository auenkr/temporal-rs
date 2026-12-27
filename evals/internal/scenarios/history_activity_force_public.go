package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var HistoryActivityForcePublic = Scenario{Name: "history_activity_force_public", Once: true, Run: func(ctx context.Context, env *Env) error {
	frontend, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer frontend.Close()
	api := ws.NewWorkflowServiceClient(frontend)
	ns, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var cases []pausedWorkflow
	var canceled []pendingCancelProbe
	var failures []error
	for _, explicit := range []bool{false, true} {
		queue := "public-force-" + uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "public-force")
		if err != nil {
			return err
		}
		workflow := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: run.GetID(), queue: queue}, runID: run.GetRunID()}
		if err := workflow.scheduleByIDActivity(ctx); err != nil {
			return err
		}
		if err := workflow.publicForce(ctx, api, explicit, false); err != nil {
			failures = append(failures, fmt.Errorf("explicit run=%t: %w", explicit, err))
		}
		cases = append(cases, workflow)
		for _, payload := range []string{"result", "cancel", "failure"} {
			probe, err := newPendingCancelProbe(ctx, env, ns.GetNamespaceInfo().GetId(), explicit, payload)
			if err != nil {
				return err
			}
			if err := probe.check(ctx, api, false); err != nil {
				failures = append(failures, fmt.Errorf("explicit run=%t oversized %s: %w", explicit, payload, err))
			}
			canceled = append(canceled, probe)
		}
	}
	if len(failures) != 0 {
		return errors.Join(failures...)
	}
	if err := cases[0].swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	for _, workflow := range cases {
		if err := workflow.publicForce(ctx, api, true, true); err != nil {
			return fmt.Errorf("Go takeover for %s: %w", workflow.id, err)
		}
	}
	for _, probe := range canceled {
		if err := probe.check(ctx, api, true); err != nil {
			return fmt.Errorf("Go takeover for pending cancellation %s: %w", probe.id, err)
		}
	}
	return nil
}}

func (w pausedWorkflow) publicForce(ctx context.Context, api ws.WorkflowServiceClient, explicit, takeover bool) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	reader := history.NewHistoryServiceClient(conn)
	complete := func(runID, activity, identity string, data []byte) error {
		_, err := api.RespondActivityTaskCompletedById(ctx, &ws.RespondActivityTaskCompletedByIdRequest{
			Namespace: w.env.Namespace, WorkflowId: w.id, RunId: runID, ActivityId: activity, Identity: identity,
			Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: data}}},
		})
		return err
	}
	if !takeover {
		runID := ""
		if explicit {
			runID = w.runID
		}
		request := &history.DescribeMutableStateRequest{NamespaceId: w.namespaceID, Execution: w.execution(w.runID)}
		before, err := reader.DescribeMutableState(ctx, request)
		if err != nil {
			return err
		}
		pending := before.GetDatabaseMutableState().GetActivityInfos()[5]
		if pending.GetActivityId() != "a" || pending.GetAttempt() != 1 || pending.GetStartedEventId() != common.EmptyEventID || pending.GetStartedTime() != nil {
			return fmt.Errorf("expected unstarted activity: %v", pending)
		}
		long := strings.Repeat("x", 1001)
		if err := terminalStatus(complete(runID, "", long, nil), serviceerror.NewInvalidArgument("ActivityId is not set on request.")); err != nil {
			return fmt.Errorf("activity before identity: %w", err)
		}
		if err := terminalStatus(complete(runID, "a", long, nil), serviceerror.NewInvalidArgument("Identity length exceeds limit.")); err != nil {
			return fmt.Errorf("long identity: %w", err)
		}
		if err := terminalStatus(complete(runID, "a", "force", make([]byte, 2*1024*1024+1)), consts.ErrActivityTaskNotFound); err != nil {
			return fmt.Errorf("oversized result routed to failure: %w", err)
		}
		if err := w.rejectUnstartedPublicFailure(ctx, api, runID); err != nil {
			return err
		}
		after, err := reader.DescribeMutableState(ctx, request)
		if err != nil {
			return err
		}
		if !proto.Equal(pending, after.GetDatabaseMutableState().GetActivityInfos()[5]) {
			return fmt.Errorf("rejected public completion changed the persisted activity")
		}
		if err := complete(runID, "a", "force", []byte("forced")); err != nil {
			return fmt.Errorf("public completion before poll: %w", err)
		}
	}
	for _, runID := range []string{"", w.runID} {
		want := serviceerror.NewNotFound("cannot find pending activity with ActivityID a, check workflow execution history for more details")
		if err := terminalStatus(complete(runID, "a", "replay", []byte("replacement")), want); err != nil {
			return fmt.Errorf("public replay with run %q: %w", runID, err)
		}
	}
	return w.verifyForcedActivity(ctx, reader)
}
