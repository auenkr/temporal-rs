package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	failurepb "go.temporal.io/api/failure/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/failure"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryActivityPausedFinal(enabled bool) Scenario {
	name := "history_activity_paused_final"
	if enabled {
		name = "history_activity_paused_stamp"
	}
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		return runPausedFinal(ctx, env, enabled)
	}}
}

func runPausedFinal(ctx context.Context, env *Env, enabled bool) error {
	var increment int32
	if enabled {
		increment = 1
	}
	limited, err := setupNamespace(ctx, env.Cluster, "failure-limited", false)
	if err != nil {
		return err
	}
	defer limited.Close()
	service := limited.Client.WorkflowService()
	ns, err := service.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: limited.Namespace})
	if err != nil {
		return err
	}
	var probes []failureLimitProbe
	for _, owner := range []string{"original", "takeover"} {
		for _, size := range []int{513, 769} {
			workflow := resetWorkflow{env: limited, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "paused-final-" + uuid.NewString()}
			run, err := limited.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflow.id, TaskQueue: workflow.queue}, "paused-final")
			if err != nil {
				return err
			}
			probe := failureLimitProbe{pausedWorkflow{workflow, run.GetRunID()}, fmt.Sprintf("paused-%s-%d", owner, size), make(map[string]*failurepb.Failure)}
			policy := &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 2}
			if err := probe.failAttempts(ctx, []int{384}, 0, false, policy); err != nil {
				return fmt.Errorf("%s first attempt: %w", probe.label, err)
			}
			if err := probe.checkPausedFinal(ctx, false, false, 2, increment); err != nil {
				return err
			}
			input := &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "paused"}}}
			input.Message = strings.Repeat("p", size-proto.Size(input)-3)
			if proto.Size(input) != size {
				return fmt.Errorf("expected %d bytes, got %d", size, proto.Size(input))
			}
			if err := probe.failRetryAttempt(ctx, input, 2, true); err != nil {
				return fmt.Errorf("%s paused failure: %w", probe.label, err)
			}
			want := failure.NewServerFailure(common.FailureReasonFailureExceedsLimit, false)
			want.Cause = failure.Truncate(input, 512)
			if size > 768 {
				want = failure.TruncateWithDepth(input, 128, 0)
			}
			probe.want["activity-0"] = want
			if err := probe.checkPausedFinal(ctx, true, false, 3, 2*increment); err != nil {
				return err
			}
			probes = append(probes, probe)
		}
	}
	terminal := &failurepb.Failure{Message: strings.Repeat("unpaused", 125), FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retry"},
	}}
	for _, takeover := range []bool{false, true} {
		pending, finished := probes[:2], probes[:2]
		if takeover {
			if err := probes[0].swapHistory(ctx, cluster.Go); err != nil {
				return err
			}
			pending, finished = probes[2:], probes
		}
		for _, probe := range pending {
			if takeover {
				if err := probe.checkPausedFinal(ctx, true, true, 3, 2*increment); err != nil {
					return err
				}
			}
			_, err := service.UnpauseActivity(ctx, &ws.UnpauseActivityRequest{
				Namespace: limited.Namespace, Execution: probe.execution(probe.runID), Identity: "eval", Activity: &ws.UnpauseActivityRequest_Id{Id: "activity-0"},
			})
			if err != nil {
				return fmt.Errorf("%s unpause: %w", probe.label, err)
			}
			if err := probe.checkPausedFinal(ctx, false, takeover, 3, 2*increment+1); err != nil {
				return err
			}
			if err := probe.failRetryAttempt(ctx, terminal, 3, false); err != nil {
				return fmt.Errorf("%s resumed failure: %w", probe.label, err)
			}
		}
		for _, probe := range finished {
			if err := probe.checkFinalFailure(ctx, terminal, takeover, 3, nil); err != nil {
				return fmt.Errorf("%s: %w", probe.label, err)
			}
		}
	}
	return nil
}

func (probe failureLimitProbe) checkPausedFinal(ctx context.Context, paused, takeover bool, attempt, stamp int32) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	response, err := history.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &history.DescribeMutableStateRequest{
		NamespaceId: probe.namespaceID, Execution: probe.execution(probe.runID),
	})
	if err != nil {
		return err
	}
	state := response.GetDatabaseMutableState()
	activity := state.GetActivityInfos()[5]
	var want *failurepb.Failure
	if paused || attempt == 2 {
		want = probe.want["activity-0"]
	}
	if state.GetNextEventId() != 6 || len(state.GetActivityInfos()) != 1 || activity.GetActivityId() != "activity-0" ||
		activity.GetAttempt() != attempt || activity.GetStamp() != stamp || activity.GetRetryMaximumAttempts() != 2 || activity.GetPaused() != paused || (activity.GetPauseInfo() != nil) != paused ||
		activity.GetStartedEventId() != common.EmptyEventID || activity.GetStartedTime() != nil || activity.GetStartedClock() != nil || activity.GetRequestId() != "" ||
		!proto.Equal(activity.GetRetryLastFailure(), want) {
		return fmt.Errorf("%s paused=%t next=%d want attempt=%d stamp=%d activity=%v", probe.label, paused, state.GetNextEventId(), attempt, stamp, activity)
	}
	fmt.Printf("failure limit case=%s paused=%t takeover=%t attempt=%d retained=%d stamp=%d\n", probe.label, paused, takeover, attempt, proto.Size(want), activity.GetStamp())
	return nil
}
