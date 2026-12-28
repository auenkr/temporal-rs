package workerdeployment

import (
	protocol "go.temporal.io/api/protocol/v1"
	update "go.temporal.io/api/update/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	h "go.temporal.io/api/history/v1"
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

func TestParentCommands(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	cases := []string{"create", "failed", "duplicate", "summary", "force"}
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
			parent := func(ctx workflow.Context, args *deploy.WorkerDeploymentWorkflowArgs) error {
				return Workflow(ctx, func() DeploymentWorkflowVersion { return VersionDataRevisionNumber }, func() int { return 100 }, func() bool { return false }, args)
			}
			params := &deploy.WorkerDeploymentWorkflowArgs{NamespaceName: queue, NamespaceId: "fixture-id", DeploymentName: "demo"}
			if scenario == "duplicate" || scenario == "summary" {
				params.State = &deploy.WorkerDeploymentLocalState{Versions: map[string]*deploy.WorkerDeploymentVersionSummary{"demo.build": {Version: "demo.build", CreateRequestId: "request-1", CreateTime: timestamppb.New(time.Unix(123, 0))}}}
			}
			var accepted int64
			var responded bool
			var starts, memos int
			opts := workflow.RegisterOptions{Name: WorkerDeploymentWorkflowType}
			w.RegisterWorkflowWithOptions(parent, opts)
			require.NoError(t, w.Start())
			defer w.Stop()
			input, err := dc.ToPayloads(params)
			require.NoError(t, err)
			typ := &common.WorkflowType{Name: WorkerDeploymentWorkflowType}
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
				if turn == 1 && scenario != "summary" && scenario != "force" {
					args, err := dc.ToPayloads(&deploy.CreateWorkerDeploymentVersionArgs{Identity: "mock", Version: "demo.build", RequestId: "request-1"})
					require.NoError(t, err)
					body, err := anypb.New(&update.Request{Meta: &update.Meta{UpdateId: "u"}, Input: &update.Input{Name: CreateWorkerDeploymentVersion, Args: args}})
					require.NoError(t, err)
					task.Messages = []*protocol.Message{{Id: "u/request", ProtocolInstanceId: "u", SequencingId: &protocol.Message_EventId{EventId: started - 1}, Body: body}}
				}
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
				for _, cmd := range reply.Commands {
					t.Logf("%s %v", key, cmd.CommandType)
					switch cmd.CommandType {
					case enums.COMMAND_TYPE_RECORD_MARKER:
						a := cmd.GetRecordMarkerCommandAttributes()
						e := event(hist, enums.EVENT_TYPE_MARKER_RECORDED)
						e.Attributes = &h.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &h.MarkerRecordedEventAttributes{MarkerName: a.MarkerName, Details: a.Details, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES:
						a := cmd.GetUpsertWorkflowSearchAttributesCommandAttributes()
						e := event(hist, enums.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES)
						e.Attributes = &h.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &h.UpsertWorkflowSearchAttributesEventAttributes{SearchAttributes: a.SearchAttributes, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK:
						a := cmd.GetScheduleActivityTaskCommandAttributes()
						require.Equal(t, "StartWorkerDeploymentVersionWorkflow", a.ActivityType.Name)
						var req deploy.StartWorkerDeploymentVersionRequest
						require.NoError(t, dc.FromPayloads(a.Input, &req))
						require.True(t, proto.Equal(&req, &deploy.StartWorkerDeploymentVersionRequest{DeploymentName: "demo", BuildId: "build", RequestId: "request-1", Identity: "mock"}))
						starts++
						e := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
						scheduled = e.EventId
						e.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input, StartToCloseTimeout: a.StartToCloseTimeout, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES:
						a := cmd.GetModifyWorkflowPropertiesCommandAttributes()
						memos++
						var memo deploy.WorkerDeploymentWorkflowMemo
						require.NoError(t, dc.FromPayload(a.UpsertedMemo.Fields[WorkerDeploymentMemoField], &memo))
						require.Equal(t, "demo", memo.DeploymentName)
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED)
						e.Attributes = &h.HistoryEvent_WorkflowPropertiesModifiedEventAttributes{WorkflowPropertiesModifiedEventAttributes: &h.WorkflowPropertiesModifiedEventAttributes{UpsertedMemo: a.UpsertedMemo, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_PROTOCOL_MESSAGE:
						id := cmd.GetProtocolMessageCommandAttributes().MessageId
						var message *protocol.Message
						for _, m := range reply.Messages {
							if m.Id == id {
								message = m
							}
						}
						require.NotNil(t, message)
						switch id {
						case "u/accept":
							require.Zero(t, accepted)
							var a update.Acceptance
							require.NoError(t, message.Body.UnmarshalTo(&a))
							e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED)
							accepted = e.EventId
							e.Attributes = &h.HistoryEvent_WorkflowExecutionUpdateAcceptedEventAttributes{WorkflowExecutionUpdateAcceptedEventAttributes: &h.WorkflowExecutionUpdateAcceptedEventAttributes{ProtocolInstanceId: "u", AcceptedRequestMessageId: a.AcceptedRequestMessageId, AcceptedRequestSequencingEventId: a.AcceptedRequestSequencingEventId, AcceptedRequest: a.AcceptedRequest}}
						case "u/complete":
							require.Positive(t, accepted)
							require.False(t, responded)
							responded = true
							var r update.Response
							require.NoError(t, message.Body.UnmarshalTo(&r))
							if scenario == "failed" {
								require.NotNil(t, r.Outcome.GetFailure())
							} else {
								require.NotNil(t, r.Outcome.GetSuccess())
							}
							e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED)
							e.Attributes = &h.HistoryEvent_WorkflowExecutionUpdateCompletedEventAttributes{WorkflowExecutionUpdateCompletedEventAttributes: &h.WorkflowExecutionUpdateCompletedEventAttributes{Meta: r.Meta, Outcome: r.Outcome, AcceptedEventId: accepted}}
						default:
							t.Fatalf("unexpected update %s", id)
						}
					case enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION:
						a := cmd.GetContinueAsNewWorkflowExecutionCommandAttributes()
						var next deploy.WorkerDeploymentWorkflowArgs
						require.NoError(t, dc.FromPayloads(a.Input, &next))
						require.Equal(t, scenario != "force" && scenario != "summary", responded)
						require.Equal(t, map[bool]int{true: 1, false: 0}[scenario == "create" || scenario == "failed"], starts)
						require.Equal(t, map[bool]int{true: 2, false: 1}[scenario == "create" || scenario == "summary"], memos)
						if scenario == "failed" || scenario == "force" {
							require.Empty(t, next.State.Versions)
						} else {
							require.Equal(t, "request-1", next.State.Versions["demo.build"].CreateRequestId)
						}
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW)
						e.Attributes = &h.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes{WorkflowExecutionContinuedAsNewEventAttributes: &h.WorkflowExecutionContinuedAsNewEventAttributes{WorkflowType: typ, Input: a.Input, WorkflowTaskCompletedEventId: completed, NewExecutionRunId: uuid.NewString()}}
						finished = true
					default:
						t.Fatalf("unexpected %v", cmd)
					}
				}
				if finished {
					saveFixture(t, scenario+".pb", hist)
					r, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: dc})
					require.NoError(t, err)
					r.RegisterWorkflowWithOptions(parent, opts)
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
					if turn == 0 && (scenario == "summary" || scenario == "force") {
						name := ForceCANSignalName
						var data proto.Message = &deploy.ForceCANDeploymentSignalArgs{}
						if scenario == "summary" {
							name = SyncVersionSummarySignal
							data = &deploy.WorkerDeploymentVersionSummary{Version: "demo.build", CreateRequestId: "ignored", CreateTime: timestamppb.New(time.Unix(456, 0))}
						}
						signal, err := dc.ToPayloads(data)
						require.NoError(t, err)
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
						e.Attributes = &h.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: &h.WorkflowExecutionSignaledEventAttributes{SignalName: name, Input: signal}}
					}
				}
			}
			t.Fatal("workflow did not close")
		})
	}
}
