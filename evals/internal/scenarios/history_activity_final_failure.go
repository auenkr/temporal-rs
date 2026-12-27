package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var HistoryActivityFinalFailure = Scenario{Name: "history_activity_final_failure", Once: true, Run: runFinalFailures}

func runFinalFailures(ctx context.Context, env *Env) error {
	limited, err := setupNamespace(ctx, env.Cluster, "failure-limited", false)
	if err != nil {
		return err
	}
	defer limited.Close()
	ns, err := limited.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: limited.Namespace})
	if err != nil {
		return err
	}
	var probes []failureLimitProbe
	for _, owner := range []string{"original", "takeover"} {
		for _, size := range []int{513, 769} {
			workflow := resetWorkflow{env: limited, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "final-" + uuid.NewString()}
			run, err := limited.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflow.id, TaskQueue: workflow.queue}, "final-failure")
			if err != nil {
				return err
			}
			probe := failureLimitProbe{pausedWorkflow{workflow, run.GetRunID()}, fmt.Sprintf("%s-%d", owner, size), make(map[string]*failurepb.Failure)}
			policy := &commonpb.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 2}
			if err := probe.failAttempts(ctx, []int{size}, 512, size > 768, policy); err != nil {
				return fmt.Errorf("%s: %w", probe.label, err)
			}
			probes = append(probes, probe)
		}
	}
	if err := checkFailureLimits(ctx, probes, false); err != nil {
		return err
	}
	terminal := &failurepb.Failure{Message: strings.Repeat("final", 200), Source: "worker", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "retry"},
	}}
	for _, takeover := range []bool{false, true} {
		pending := probes[:2]
		if takeover {
			if err := probes[0].swapHistory(ctx, cluster.Go); err != nil {
				return err
			}
			pending = probes[2:]
			if err := checkFailureLimits(ctx, pending, true); err != nil {
				return err
			}
		}
		for _, probe := range pending {
			if err := probe.failRetryAttempt(ctx, terminal, 2, false); err != nil {
				return fmt.Errorf("%s: %w", probe.label, err)
			}
		}
		completed := probes[:2]
		if takeover {
			completed = probes
		}
		for _, probe := range completed {
			if err := probe.checkFinalFailure(ctx, terminal, takeover, 2, probe.want["activity-0"]); err != nil {
				return fmt.Errorf("%s: %w", probe.label, err)
			}
		}
	}
	return nil
}

func (probe failureLimitProbe) failRetryAttempt(ctx context.Context, terminal *failurepb.Failure, attempt int32, pause bool) error {
	service := probe.env.Client.WorkflowService()
	for {
		task, err := service.PollActivityTaskQueue(ctx, &ws.PollActivityTaskQueueRequest{
			Namespace: probe.env.Namespace, Identity: "final-worker", TaskQueue: &taskqueuepb.TaskQueue{Name: probe.queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		})
		if err != nil {
			return err
		}
		if len(task.GetTaskToken()) == 0 {
			continue
		}
		if task.GetAttempt() != attempt || task.GetActivityId() != "activity-0" || task.GetWorkflowExecution().GetRunId() != probe.runID {
			return fmt.Errorf("unexpected retry: %v", task)
		}
		if pause {
			_, err := service.PauseActivity(ctx, &ws.PauseActivityRequest{
				Namespace: probe.env.Namespace, Execution: probe.execution(probe.runID), Identity: "eval", RequestId: "pause-final", Reason: "retry limit",
				Activity: &ws.PauseActivityRequest_Id{Id: task.GetActivityId()},
			})
			if err != nil {
				return err
			}
		}
		_, err = service.RespondActivityTaskFailed(ctx, &ws.RespondActivityTaskFailedRequest{
			Namespace: probe.env.Namespace, TaskToken: task.GetTaskToken(), Identity: "final-worker", Failure: terminal,
		})
		return err
	}
}

func (probe failureLimitProbe) checkFinalFailure(ctx context.Context, terminal *failurepb.Failure, takeover bool, attempt int32, prior *failurepb.Failure) error {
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
	events, err := probe.history(ctx, probe.runID)
	if err != nil {
		return err
	}
	if len(state.GetActivityInfos()) != 0 || state.GetNextEventId() != 9 || state.GetExecutionInfo().GetWorkflowTaskScheduledEventId() != 8 || len(events) != 8 || events[7].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("pending=%d next=%d events=%v", len(state.GetActivityInfos()), state.GetNextEventId(), events)
	}
	started := events[5].GetActivityTaskStartedEventAttributes()
	want := &historypb.ActivityTaskFailedEventAttributes{ScheduledEventId: 5, StartedEventId: 6, Identity: "final-worker", Failure: terminal, RetryState: enumspb.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED}
	if started.GetScheduledEventId() != 5 || started.GetAttempt() != attempt || !proto.Equal(started.GetLastFailure(), prior) || !proto.Equal(events[6].GetActivityTaskFailedEventAttributes(), want) {
		return fmt.Errorf("unexpected prior or terminal failure: %v %v", events[5], events[6])
	}
	fmt.Printf("failure limit terminal=%s takeover=%t prior=%d final=%d\n", probe.label, takeover, proto.Size(started.GetLastFailure()), proto.Size(terminal))
	return nil
}
