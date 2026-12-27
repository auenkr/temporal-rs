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
	failurepb "go.temporal.io/api/failure/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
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

var HistoryActivityTimeoutFirst = Scenario{Name: "history_activity_timeout_first", Once: true, Run: runTimeoutFirst}

func runTimeoutFirst(ctx context.Context, env *Env) error {
	kind := enumspb.TIMEOUT_TYPE_HEARTBEAT
	raw := failure.NewTimeoutFailure(fmt.Sprintf(common.FailureReasonActivityTimeout, kind.String()), kind)
	if proto.Size(raw) != 40 {
		return fmt.Errorf("timeout fixture requires 40 bytes, got %d: %v", proto.Size(raw), raw)
	}
	wrapped := failure.NewServerFailure(common.FailureReasonFailureExceedsLimit, false)
	wrapped.Cause = failure.Truncate(raw, 39)
	details := &commonpb.Payloads{Payloads: []*commonpb.Payload{
		{Metadata: map[string][]byte{"encoding": []byte("binary/plain")}, Data: []byte(strings.Repeat("progress", 576))},
		{Data: []byte("tail")},
	}}
	var original, restored []failureLimitProbe
	for _, test := range []struct {
		name string
		want *failurepb.Failure
	}{
		{"timeout-at", raw},
		{"timeout-over", wrapped},
		{"timeout-total", failure.TruncateWithDepth(raw, 128, 0)},
	} {
		owner, err := setupNamespace(ctx, env.Cluster, test.name, false)
		if err != nil {
			return err
		}
		defer owner.Close()
		ns, err := owner.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: owner.Namespace})
		if err != nil {
			return err
		}
		for _, phase := range []string{"original", "restored"} {
			workflow := resetWorkflow{env: owner, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "timeout-first-" + uuid.NewString()}
			run, err := owner.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflow.id, TaskQueue: workflow.queue}, "timeout-first")
			if err != nil {
				return err
			}
			probe := failureLimitProbe{pausedWorkflow{workflow, run.GetRunID()}, test.name + "-" + phase, map[string]*failurepb.Failure{"activity-0": test.want}}
			if err := probe.startHeartbeatTimeout(ctx, details); err != nil {
				return fmt.Errorf("%s: %w", probe.label, err)
			}
			if phase == "original" {
				original = append(original, probe)
			} else {
				restored = append(restored, probe)
			}
		}
	}
	all := append(original, restored...)
	terminal := &failurepb.Failure{Message: "second attempt", Cause: &failurepb.Failure{Message: "explicit cause"}, FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retry"},
	}}
	for _, takeover := range []bool{false, true} {
		pending, finish, completed := all, original, original
		if takeover {
			if err := original[0].swapHistory(ctx, cluster.Go); err != nil {
				return err
			}
			pending, finish, completed = restored, restored, all
		}
		if err := checkTimeoutRetries(ctx, pending, details, takeover); err != nil {
			return err
		}
		for _, probe := range finish {
			if err := probe.respondToRetry(ctx, terminal, 2, false, details); err != nil {
				return fmt.Errorf("%s delivery: %w", probe.label, err)
			}
		}
		for _, probe := range completed {
			if err := probe.checkFinalFailure(ctx, terminal, takeover, 2, probe.want["activity-0"]); err != nil {
				return fmt.Errorf("%s final: %w", probe.label, err)
			}
		}
	}
	return nil
}

func (probe failureLimitProbe) startHeartbeatTimeout(ctx context.Context, details *commonpb.Payloads) error {
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "activity-0", ActivityType: &commonpb.ActivityType{Name: "retry"}, TaskQueue: &taskqueuepb.TaskQueue{Name: probe.queue},
		StartToCloseTimeout: durationpb.New(time.Minute), HeartbeatTimeout: durationpb.New(5 * time.Second),
		RetryPolicy: &commonpb.RetryPolicy{InitialInterval: durationpb.New(10 * time.Second), MaximumAttempts: 2},
	}
	if err := probe.sendCommands(ctx, probe.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
	}); err != nil {
		return err
	}
	task, err := probe.pollActivity(ctx)
	if err != nil {
		return err
	}
	response, err := probe.env.Client.WorkflowService().RecordActivityTaskHeartbeat(ctx, &ws.RecordActivityTaskHeartbeatRequest{
		Namespace: probe.env.Namespace, TaskToken: task.GetTaskToken(), Identity: "timeout-first", Details: details,
	})
	if err != nil || response.GetCancelRequested() || response.GetActivityPaused() || response.GetActivityReset() {
		return fmt.Errorf("unexpected heartbeat %v: %v", response, err)
	}
	return nil
}

func checkTimeoutRetries(ctx context.Context, probes []failureLimitProbe, details *commonpb.Payloads, takeover bool) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	for _, probe := range probes {
		if err := eventually(ctx, 30*time.Second, func() error {
			response, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: probe.execution(probe.runID)})
			if err != nil {
				return err
			}
			state := response.GetDatabaseMutableState()
			activity := state.GetActivityInfos()[5]
			if state.GetNextEventId() != 6 || len(state.GetActivityInfos()) != 1 || activity.GetAttempt() != 2 || activity.GetActivityId() != "activity-0" ||
				activity.GetStartedEventId() != common.EmptyEventID || !proto.Equal(activity.GetRetryLastFailure(), probe.want["activity-0"]) || !proto.Equal(activity.GetLastHeartbeatDetails(), details) {
				return fmt.Errorf("next=%d attempt=%d retained=%v heartbeat=%d", state.GetNextEventId(), activity.GetAttempt(), activity.GetRetryLastFailure(), proto.Size(activity.GetLastHeartbeatDetails()))
			}
			return nil
		}); err != nil {
			return fmt.Errorf("%s: %w", probe.label, err)
		}
		fmt.Printf("failure limit pending=%s takeover=%t retained=%d heartbeat=%d\n", probe.label, takeover, proto.Size(probe.want["activity-0"]), proto.Size(details))
	}
	return nil
}
