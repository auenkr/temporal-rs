package workerdeployment

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	h "go.temporal.io/api/history/v1"
	ns "go.temporal.io/api/namespace/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	deploy "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const queue = "fixture"

func fixtureFile(name string) string { return filepath.Join(os.Getenv("DEPLOY_DIR"), name) }
func saveFixture(t *testing.T, name string, msg proto.Message) {
	raw, err := proto.Marshal(msg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(fixtureFile(name), raw, 0600))
}

type mockService struct {
	ws.UnimplementedWorkflowServiceServer
	tasks  chan *ws.PollWorkflowTaskQueueResponse
	done   chan *ws.RespondWorkflowTaskCompletedRequest
	failed chan string
}

func (*mockService) GetSystemInfo(context.Context, *ws.GetSystemInfoRequest) (*ws.GetSystemInfoResponse, error) {
	return &ws.GetSystemInfoResponse{Capabilities: &ws.GetSystemInfoResponse_Capabilities{SdkMetadata: true}}, nil
}
func (*mockService) DescribeNamespace(context.Context, *ws.DescribeNamespaceRequest) (*ws.DescribeNamespaceResponse, error) {
	return &ws.DescribeNamespaceResponse{NamespaceInfo: &ns.NamespaceInfo{Name: queue, State: enums.NAMESPACE_STATE_REGISTERED}}, nil
}
func (s *mockService) PollWorkflowTaskQueue(ctx context.Context, r *ws.PollWorkflowTaskQueueRequest) (*ws.PollWorkflowTaskQueueResponse, error) {
	if r.TaskQueue.Name == queue {
		select {
		case task := <-s.tasks:
			return task, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	<-ctx.Done()
	return nil, ctx.Err()
}
func (s *mockService) RespondWorkflowTaskCompleted(ctx context.Context, r *ws.RespondWorkflowTaskCompletedRequest) (*ws.RespondWorkflowTaskCompletedResponse, error) {
	s.done <- r
	return &ws.RespondWorkflowTaskCompletedResponse{}, nil
}
func (s *mockService) RespondWorkflowTaskFailed(ctx context.Context, r *ws.RespondWorkflowTaskFailedRequest) (*ws.RespondWorkflowTaskFailedResponse, error) {
	s.failed <- r.String()
	return &ws.RespondWorkflowTaskFailedResponse{}, nil
}

func event(hist *h.History, kind enums.EventType) *h.HistoryEvent {
	e := &h.HistoryEvent{EventId: int64(len(hist.Events) + 1), EventType: kind, EventTime: timestamppb.Now()}
	hist.Events = append(hist.Events, e)
	return e
}
func schedule(hist *h.History) {
	scheduled := event(hist, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
	scheduled.Attributes = &h.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &h.WorkflowTaskScheduledEventAttributes{TaskQueue: &tq.TaskQueue{Name: queue}, Attempt: 1, StartToCloseTimeout: durationpb.New(10 * time.Second)}}
	started := event(hist, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED)
	started.Attributes = &h.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &h.WorkflowTaskStartedEventAttributes{ScheduledEventId: scheduled.EventId}}
}
func completeTask(hist *h.History) int64 {
	e := event(hist, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
	e.Attributes = &h.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &h.WorkflowTaskCompletedEventAttributes{ScheduledEventId: e.EventId - 2, StartedEventId: e.EventId - 1}}
	return e.EventId
}

const firstRun = "11111111-2222-4333-8444-555555555555"

func TestVersionCommands(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	cases := []string{"v0", "v1", "failed", "started", "revisioned"}
	for _, scenario := range cases {
		t.Run(scenario, func(t *testing.T) {
			service := &mockService{tasks: make(chan *ws.PollWorkflowTaskQueueResponse, 1), done: make(chan *ws.RespondWorkflowTaskCompletedRequest, 1), failed: make(chan string, 1)}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			ws.RegisterWorkflowServiceServer(server, service)
			go server.Serve(listener)
			defer server.Stop()
			cli, err := client.Dial(client.Options{DataConverter: sdk.PreferProtoDataConverter, HostPort: listener.Addr().String(), Namespace: queue})
			require.NoError(t, err)
			defer cli.Close()
			w := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true})
			dc := sdk.PreferProtoDataConverter
			revision := InitialVersion
			if scenario == "v1" || scenario == "failed" {
				revision = AsyncSetCurrentAndRamping
			}
			if scenario == "revisioned" {
				revision = VersionDataRevisionNumber
			}
			version := func(ctx workflow.Context, args *deploy.WorkerDeploymentVersionWorkflowArgs) error {
				return VersionWorkflow(ctx, func() DeploymentWorkflowVersion { return revision }, func() time.Duration { return 5 * time.Minute }, func() time.Duration { return 3 * time.Minute }, args)
			}
			params := &deploy.WorkerDeploymentVersionWorkflowArgs{NamespaceName: queue, NamespaceId: "fixture-id", VersionState: &deploy.VersionLocalState{Version: &deploy.WorkerDeploymentVersion{DeploymentName: "demo", BuildId: "build"}, StartedDeploymentWorkflow: scenario == "started"}}
			opts := workflow.RegisterOptions{Name: WorkerDeploymentVersionWorkflowType}
			w.RegisterWorkflowWithOptions(version, opts)
			require.NoError(t, w.Start())
			defer w.Stop()
			input, err := dc.ToPayloads(params)
			require.NoError(t, err)
			typ := &common.WorkflowType{Name: WorkerDeploymentVersionWorkflowType}
			exec := &common.WorkflowExecution{WorkflowId: "execution-fixture", RunId: firstRun}
			q := &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}
			hist := &h.History{}
			start := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
			start.Attributes = &h.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &h.WorkflowExecutionStartedEventAttributes{WorkflowType: typ, TaskQueue: q, Input: input, OriginalExecutionRunId: exec.RunId, WorkflowTaskTimeout: durationpb.New(10 * time.Second)}}
			var previous int64
			for turn := 0; turn < 3; turn++ {
				schedule(hist)
				started := int64(len(hist.Events))
				task := &ws.PollWorkflowTaskQueueResponse{TaskToken: []byte("fixture"), WorkflowExecution: exec, WorkflowType: typ, History: hist, StartedEventId: started, PreviousStartedEventId: previous, Attempt: 1, WorkflowExecutionTaskQueue: q}
				key := scenario + "-" + strconv.Itoa(turn)
				saveFixture(t, key+".task", task)
				service.tasks <- task
				var reply *ws.RespondWorkflowTaskCompletedRequest
				select {
				case reply = <-service.done:
				case message := <-service.failed:
					t.Fatal(message)
				case <-time.After(20 * time.Second):
					t.Fatal("missing completion")
				}
				saveFixture(t, key+".go", reply)
				completed := completeTask(hist)
				hist.Events[completed-1].GetWorkflowTaskCompletedEventAttributes().SdkMetadata = reply.SdkMetadata
				previous = started
				scheduled := int64(0)
				finished := false
				var requestID string
				for _, cmd := range reply.Commands {
					t.Logf("%s %v", key, cmd.CommandType)
					switch cmd.CommandType {
					case enums.COMMAND_TYPE_RECORD_MARKER:
						a := cmd.GetRecordMarkerCommandAttributes()
						if a.MarkerName == "SideEffect" {
							require.Empty(t, requestID)
							require.NoError(t, dc.FromPayloads(a.Details["data"], &requestID))
							require.NoError(t, uuid.Validate(requestID))
						}
						e := event(hist, enums.EVENT_TYPE_MARKER_RECORDED)
						e.Attributes = &h.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &h.MarkerRecordedEventAttributes{MarkerName: a.MarkerName, Details: a.Details, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES:
						a := cmd.GetUpsertWorkflowSearchAttributesCommandAttributes()
						e := event(hist, enums.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES)
						e.Attributes = &h.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &h.UpsertWorkflowSearchAttributesEventAttributes{SearchAttributes: a.SearchAttributes, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK:
						a := cmd.GetScheduleActivityTaskCommandAttributes()
						require.Zero(t, turn)
						require.Zero(t, scheduled)
						require.Equal(t, "StartWorkerDeploymentWorkflow", a.ActivityType.Name)
						var req deploy.StartWorkerDeploymentRequest
						require.NoError(t, dc.FromPayloads(a.Input, &req))
						require.Equal(t, "demo", req.DeploymentName)
						require.NotEmpty(t, requestID)
						require.Equal(t, requestID, req.RequestId)
						e := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
						scheduled = e.EventId
						e.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input, StartToCloseTimeout: a.StartToCloseTimeout, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION:
						require.NotEqual(t, "failed", scenario)
						a := cmd.GetContinueAsNewWorkflowExecutionCommandAttributes()
						var next deploy.WorkerDeploymentVersionWorkflowArgs
						require.NoError(t, dc.FromPayloads(a.Input, &next))
						require.Equal(t, scenario != "revisioned", next.VersionState.StartedDeploymentWorkflow)
						require.True(t, proto.Equal(params.VersionState.Version, next.VersionState.Version))
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW)
						e.Attributes = &h.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes{WorkflowExecutionContinuedAsNewEventAttributes: &h.WorkflowExecutionContinuedAsNewEventAttributes{WorkflowType: typ, Input: a.Input, WorkflowTaskCompletedEventId: completed, NewExecutionRunId: uuid.NewString()}}
						finished = true
					case enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION:
						require.Equal(t, "failed", scenario)
						a := cmd.GetFailWorkflowExecutionCommandAttributes()
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED)
						e.Attributes = &h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &h.WorkflowExecutionFailedEventAttributes{Failure: a.Failure, WorkflowTaskCompletedEventId: completed}}
						finished = true
					default:
						t.Fatalf("unexpected %v", cmd)
					}
				}
				if turn == 0 {
					require.Equal(t, scenario != "revisioned" && scenario != "started", scheduled != 0)
					require.Equal(t, scheduled != 0, requestID != "")
				}
				if finished {
					saveFixture(t, scenario+".pb", hist)
					r, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: dc})
					require.NoError(t, err)
					r.RegisterWorkflowWithOptions(version, opts)
					require.NoError(t, r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
					return
				}
				if scheduled != 0 {
					e := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
					e.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: scheduled, Attempt: 1}}
					if scenario == "failed" {
						f := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED)
						f.Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: scheduled, StartedEventId: e.EventId, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE, Failure: &failure.Failure{Message: "mock limit", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "TooManyDeployments", NonRetryable: true}}}}}
					} else {
						f := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
						f.Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: scheduled, StartedEventId: e.EventId}}
					}
				} else {
					signal, err := dc.ToPayloads(&deploy.ForceCANVersionSignalArgs{})
					require.NoError(t, err)
					e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
					e.Attributes = &h.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: &h.WorkflowExecutionSignaledEventAttributes{SignalName: ForceCANSignalName, Input: signal}}
				}
			}
			t.Fatal("workflow did not close")
		})
	}
}
