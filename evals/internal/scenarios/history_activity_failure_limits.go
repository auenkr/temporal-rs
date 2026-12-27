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

var HistoryActivityFailureLimits = Scenario{Name: "history_activity_failure_limits", Once: true, Run: runFailureLimits}

type failureLimitProbe struct {
	pausedWorkflow
	label string
	want  map[string]*failurepb.Failure
}

func runFailureLimits(ctx context.Context, env *Env) error {
	limited, err := setupNamespace(ctx, env.Cluster, "failure-limited", false)
	if err != nil {
		return err
	}
	defer limited.Close()
	inverted, err := setupNamespace(ctx, env.Cluster, "failure-inverted", false)
	if err != nil {
		return err
	}
	defer inverted.Close()
	var probes []failureLimitProbe
	for _, test := range []struct {
		env   *Env
		label string
		sizes []int
		wrap  int
		total bool
	}{
		{env, "default-below", []int{4095}, 0, false},
		{env, "default-at", []int{4096}, 0, false},
		{env, "default-over", []int{4097}, 4096, false},
		{limited, "single-below", []int{511}, 0, false},
		{limited, "single-at", []int{512}, 0, false},
		{limited, "single-over", []int{513}, 512, false},
		{limited, "total-below", []int{384, 383}, 0, false},
		{limited, "total-at", []int{384, 384}, 0, false},
		{limited, "total-over", []int{384, 385}, 0, true},
		{limited, "total-first", []int{384, 513}, 0, true},
		{inverted, "warn-below", []int{511}, 0, false},
		{inverted, "warn-at", []int{512}, 0, false},
		{inverted, "warn-over", []int{513}, 256, false},
		{inverted, "total-disabled", []int{512, 512}, 0, false},
	} {
		ns, err := test.env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: test.env.Namespace})
		if err != nil {
			return err
		}
		workflow := resetWorkflow{env: test.env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "limits-" + uuid.NewString()}
		run, err := test.env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflow.id, TaskQueue: workflow.queue}, "failure-limits")
		if err != nil {
			return err
		}
		probe := failureLimitProbe{pausedWorkflow{workflow, run.GetRunID()}, test.label, make(map[string]*failurepb.Failure)}
		if err := probe.failAttempts(ctx, test.sizes, test.wrap, test.total, &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Hour), MaximumAttempts: 3}); err != nil {
			return fmt.Errorf("%s: %w", test.label, err)
		}
		probes = append(probes, probe)
	}
	for _, takeover := range []bool{false, true} {
		if takeover {
			if err := probes[0].swapHistory(ctx, cluster.Go); err != nil {
				return err
			}
		}
		if err := checkFailureLimits(ctx, probes, takeover); err != nil {
			return err
		}
	}
	return nil
}

func (probe failureLimitProbe) failAttempts(ctx context.Context, sizes []int, wrap int, total bool, policy *commonpb.RetryPolicy) error {
	return probe.failAttemptsWithHeartbeat(ctx, sizes, wrap, total, policy, nil)
}

func (probe failureLimitProbe) failAttemptsWithHeartbeat(ctx context.Context, sizes []int, wrap int, total bool, policy *commonpb.RetryPolicy, heartbeat *durationpb.Duration) error {
	var commands []*commandpb.Command
	for index := range sizes {
		schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
			ActivityId: fmt.Sprintf("activity-%d", index), ActivityType: &commonpb.ActivityType{Name: "retry"}, TaskQueue: &taskqueuepb.TaskQueue{Name: probe.queue},
			StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: policy, HeartbeatTimeout: heartbeat,
		}
		commands = append(commands, &commandpb.Command{CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
			Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule}})
	}
	if err := probe.sendCommands(ctx, probe.runID, commands...); err != nil {
		return err
	}
	for index, size := range sizes {
		task, err := probe.pollActivity(ctx)
		if err != nil {
			return err
		}
		input := &failurepb.Failure{FailureInfo: &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retry"}}}
		input.Message = strings.Repeat("x", size-proto.Size(input)-3)
		if proto.Size(input) != size || task.GetWorkflowExecution().GetRunId() != probe.runID || probe.want[task.GetActivityId()] != nil {
			return fmt.Errorf("unexpected failure size %d or activity %s", proto.Size(input), task.GetActivityId())
		}
		want := input
		if index == len(sizes)-1 {
			switch {
			case total:
				want = failure.TruncateWithDepth(input, 128, 0)
			case wrap > 0:
				want = failure.NewServerFailure(common.FailureReasonFailureExceedsLimit, false)
				want.Cause = failure.Truncate(input, wrap)
			}
		}
		probe.want[task.GetActivityId()] = want
		_, err = probe.env.Client.WorkflowService().RespondActivityTaskFailed(ctx, &ws.RespondActivityTaskFailedRequest{
			Namespace: probe.env.Namespace, TaskToken: task.GetTaskToken(), Identity: "eval", Failure: input,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func checkFailureLimits(ctx context.Context, probes []failureLimitProbe, takeover bool) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := history.NewHistoryServiceClient(conn)
	for _, probe := range probes {
		response, err := service.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: probe.namespaceID, Execution: probe.execution(probe.runID)})
		if err != nil {
			return fmt.Errorf("%s: %w", probe.label, err)
		}
		activities := response.GetDatabaseMutableState().GetActivityInfos()
		if len(activities) != len(probe.want) {
			return fmt.Errorf("%s: got %d pending activities", probe.label, len(activities))
		}
		retained := 0
		for index := 0; index < len(probe.want); index++ {
			activity := activities[int64(5+index)]
			id := fmt.Sprintf("activity-%d", index)
			got := activity.GetRetryLastFailure()
			if activity.GetActivityId() != id || activity.GetAttempt() != 2 || got == nil || !proto.Equal(got, probe.want[id]) {
				return fmt.Errorf("%s %s: attempt=%d got %v want %v", probe.label, id, activity.GetAttempt(), got, probe.want[id])
			}
			retained += proto.Size(got)
		}
		fmt.Printf("failure limit case=%s takeover=%t retained=%d\n", probe.label, takeover, retained)
	}
	return nil
}
