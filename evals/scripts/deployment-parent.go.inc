package workerdeployment

import (
	deployment "go.temporal.io/api/deployment/v1"
	protocol "go.temporal.io/api/protocol/v1"
	update "go.temporal.io/api/update/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"net"
	"os"
	"strconv"
	"strings"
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
	batch := os.Getenv("DEPLOY_BATCH") == "1"
	if batch {
		cases = []string{"batch_set", "batch_change", "batch_clear", "batch_empty", "batch_zero", "batch_nowait", "batch_describe_failed", "batch_sync_failed", "batch_wait_failed"}
	}
	for _, scenario := range cases {
		t.Run(scenario, func(t *testing.T) {
			fail := scenario == "failed" || strings.HasSuffix(scenario, "_failed")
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
				return Workflow(ctx, func() DeploymentWorkflowVersion {
					if batch {
						return InitialVersion
					}
					return VersionDataRevisionNumber
				}, func() int { return 100 }, func() bool { return false }, args)
			}
			params := &deploy.WorkerDeploymentWorkflowArgs{NamespaceName: queue, NamespaceId: "fixture-id", DeploymentName: "demo"}
			if scenario == "duplicate" || scenario == "summary" {
				params.State = &deploy.WorkerDeploymentLocalState{Versions: map[string]*deploy.WorkerDeploymentVersionSummary{"demo.build": {Version: "demo.build", CreateRequestId: "request-1", CreateTime: timestamppb.New(time.Unix(123, 0))}}}
			}
			var plan *batchPlan
			if batch {
				plan = newBatchPlan(scenario, params)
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
			for turn := 0; turn < 12; turn++ {
				schedule(hist)
				started := int64(len(hist.Events))
				task := &ws.PollWorkflowTaskQueueResponse{TaskToken: []byte("fixture"), WorkflowExecution: exec, WorkflowType: typ, History: hist, StartedEventId: started, PreviousStartedEventId: previous, Attempt: 1, WorkflowExecutionTaskQueue: q}
				if turn == 1 && scenario != "summary" && scenario != "force" {
					args, err := dc.ToPayloads(&deploy.CreateWorkerDeploymentVersionArgs{Identity: "mock", Version: "demo.build", RequestId: "request-1"})
					require.NoError(t, err)
					method := CreateWorkerDeploymentVersion
					if batch {
						method = SetRampingVersion
						args, err = dc.ToPayloads(plan.update)
						require.NoError(t, err)
					}
					body, err := anypb.New(&update.Request{Meta: &update.Meta{UpdateId: "u"}, Input: &update.Input{Name: method, Args: args}})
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
				var result *common.Payloads
				var activityFailed bool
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
						require.Zero(t, scheduled)
						if batch {
							result, activityFailed = plan.activity(t, a.ActivityType.Name, a.Input)
						} else {
							require.Equal(t, "StartWorkerDeploymentVersionWorkflow", a.ActivityType.Name)
							var req deploy.StartWorkerDeploymentVersionRequest
							require.NoError(t, dc.FromPayloads(a.Input, &req))
							require.True(t, proto.Equal(&req, &deploy.StartWorkerDeploymentVersionRequest{DeploymentName: "demo", BuildId: "build", RequestId: "request-1", Identity: "mock"}))
						}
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
							if fail {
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
						if batch {
							require.True(t, responded)
							plan.verify(t, &next, starts, memos, fail)
						} else {
							require.Equal(t, scenario != "force" && scenario != "summary", responded)
							require.Equal(t, map[bool]int{true: 1, false: 0}[scenario == "create" || scenario == "failed"], starts)
							require.Equal(t, map[bool]int{true: 2, false: 1}[scenario == "create" || scenario == "summary"], memos)
							if scenario == "failed" || scenario == "force" {
								require.Empty(t, next.State.Versions)
							} else {
								require.Equal(t, "request-1", next.State.Versions["demo.build"].CreateRequestId)
							}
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
					if scenario == "failed" || activityFailed {
						f := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED)
						f.Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: scheduled, StartedEventId: e.EventId, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE, Failure: &failure.Failure{Message: "mock limit", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "TooManyDeployments", NonRetryable: true}}}}}
					} else {
						f := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
						f.Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: scheduled, StartedEventId: e.EventId, Result: result}}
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

type batchPlan struct {
	mode    string
	update  *deploy.SetRampingVersionArgs
	want    []string
	index   int
	batch   int
	pending map[string]int64
}

const batchDescribe = "DescribeVersionFromWorkerDeployment"
const batchSync = "SyncDeploymentVersionUserDataFromWorkerDeployment"
const batchWait = "CheckUnversionedRampUserDataPropagation"

func newBatchPlan(mode string, p *deploy.WorkerDeploymentWorkflowArgs) *batchPlan {
	r := &deployment.RoutingConfig{CurrentVersion: "demo.build", RevisionNumber: 7}
	p.State = &deploy.WorkerDeploymentLocalState{RoutingConfig: r, SyncBatchSize: 2, CreateTime: timestamppb.New(time.Unix(11, 0)), ConflictToken: []byte("existing")}
	update := &deploy.SetRampingVersionArgs{Identity: "fixture", Version: "__unversioned__", Percentage: 37.5, ConflictToken: []byte("existing")}
	if mode == "batch_clear" || mode == "batch_change" {
		r.RampingVersion = "__unversioned__"
		r.RampingVersionPercentage = 25
		r.RampingVersionChangedTime = timestamppb.New(time.Unix(22, 0))
		if mode == "batch_clear" {
			update.Version = ""
			update.Percentage = 0
		}
	}
	want := []string{batchDescribe, batchSync, batchWait, batchSync, batchWait}
	switch mode {
	case "batch_empty", "batch_describe_failed":
		want = want[:1]
	case "batch_zero":
		p.State.SyncBatchSize = 0
		want = want[:3]
	case "batch_nowait":
		want = []string{batchDescribe, batchSync, batchSync, batchWait}
	case "batch_sync_failed":
		want = want[:4]
	case "batch_wait_failed":
		want = want[:3]
	}
	return &batchPlan{mode: mode, update: update, want: want}
}
func (p *batchPlan) activity(t *testing.T, name string, input *common.Payloads) (*common.Payloads, bool) {
	t.Helper()
	require.Less(t, p.index, len(p.want))
	require.Equal(t, p.want[p.index], name)
	p.index++
	failed := p.index == len(p.want) && strings.HasSuffix(p.mode, "_failed")
	dc := sdk.PreferProtoDataConverter
	var result proto.Message
	switch name {
	case batchDescribe:
		var req deploy.DescribeVersionFromWorkerDeploymentActivityArgs
		require.NoError(t, dc.FromPayloads(input, &req))
		require.Equal(t, "demo.build", req.Version)
		out := &deploy.DescribeVersionFromWorkerDeploymentActivityResult{}
		if p.mode != "batch_empty" {
			out.TaskQueueInfos = []*deployment.WorkerDeploymentVersionInfo_VersionTaskQueueInfo{
				{Name: "z", Type: 1}, {Name: "a", Type: 2}, {Name: "m", Type: 1}, {Name: "a", Type: 1}, {Name: "a", Type: 2},
			}
		}
		result = out
	case batchSync:
		var req deploy.SyncDeploymentVersionUserDataRequest
		require.NoError(t, dc.FromPayloads(input, &req))
		require.Equal(t, "demo", req.DeploymentName)
		require.Nil(t, req.Version)
		require.False(t, req.ForgetVersion)
		want := []string{"a", "m"}
		if p.batch > 0 {
			want = []string{"z"}
		} else if p.mode == "batch_zero" {
			want = append(want, "z")
		}
		require.Len(t, req.Sync, len(want))
		p.pending = map[string]int64{}
		for i, q := range req.Sync {
			require.Equal(t, want[i], q.Name)
			types := []enums.TaskQueueType{1}
			if q.Name == "a" {
				types = []enums.TaskQueueType{2, 1, 2}
			}
			require.Equal(t, types, q.Types)
			require.Nil(t, q.Data.Version)
			require.NotNil(t, q.Data.RoutingUpdateTime)
			require.Equal(t, p.update.Percentage, q.Data.RampPercentage)
			if p.mode == "batch_clear" {
				require.Nil(t, q.Data.RampingSinceTime)
			} else if p.mode == "batch_change" {
				require.EqualValues(t, 22, q.Data.RampingSinceTime.Seconds)
			} else {
				require.True(t, proto.Equal(q.Data.RoutingUpdateTime, q.Data.RampingSinceTime))
			}
			p.pending[q.Name] = 9007199254740993 + int64(i)
		}
		if p.mode == "batch_nowait" && p.batch == 0 {
			p.pending = nil
		}
		p.batch++
		result = &deploy.SyncDeploymentVersionUserDataResponse{TaskQueueMaxVersions: p.pending}
	case batchWait:
		var req deploy.CheckWorkerDeploymentUserDataPropagationRequest
		require.NoError(t, dc.FromPayloads(input, &req))
		require.NotEmpty(t, p.pending)
		require.Equal(t, p.pending, req.TaskQueueMaxVersions)
	}
	if failed || result == nil {
		return nil, failed
	}
	out, err := dc.ToPayloads(result)
	require.NoError(t, err)
	return out, false
}
func (p *batchPlan) verify(t *testing.T, next *deploy.WorkerDeploymentWorkflowArgs, starts, memos int, failed bool) {
	require.Equal(t, len(p.want), starts)
	require.EqualValues(t, 7, next.State.RoutingConfig.RevisionNumber)
	if failed {
		require.Zero(t, memos)
		require.Equal(t, []byte("existing"), next.State.ConflictToken)
		require.Empty(t, next.State.RoutingConfig.RampingVersion)
		require.Empty(t, next.State.LastModifierIdentity)
	} else {
		require.Equal(t, 1, memos)
		require.Equal(t, "fixture", next.State.LastModifierIdentity)
		require.NotEqual(t, []byte("existing"), next.State.ConflictToken)
		require.Equal(t, p.update.Version, next.State.RoutingConfig.RampingVersion)
		require.Equal(t, p.update.Percentage, next.State.RoutingConfig.RampingVersionPercentage)
	}
}
