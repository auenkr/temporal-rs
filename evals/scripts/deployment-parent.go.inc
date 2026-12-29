package workerdeployment

import (
	compute "go.temporal.io/api/compute/v1"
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
	asyncRamp := os.Getenv("DEPLOY_ASYNC") == "1"
	var captured *deploy.SyncVersionStateUpdateArgs
	batch := asyncRamp || os.Getenv("DEPLOY_BATCH") == "1"
	if batch {
		cases = []string{"batch_set", "batch_change", "batch_clear", "batch_empty", "batch_zero", "batch_nowait", "batch_describe_failed", "batch_sync_failed", "batch_wait_failed"}
	}
	if asyncRamp {
		cases = []string{"async_set", "async_change", "async_clear", "async_identity", "async_sync_failed", "version_batches", "version_write_error", "version_wait_error", "version_empty", "version_zero"}
	}
	provision := os.Getenv("DEPLOY_PROVISION") == "1"
	if provision {
		require.False(t, batch)
		cases = []string{"provision_ok", "provision_nil", "provision_update_failed", "provision_start_failed", "provision_cleanup_failed", "provision_duplicate"}
	}
	for _, scenario := range cases {
		child := strings.HasPrefix(scenario, "version_")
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
					if batch && !asyncRamp {
						return InitialVersion
					}
					return VersionDataRevisionNumber
				}, func() int { return 100 }, func() bool { return false }, args)
			}
			params := &deploy.WorkerDeploymentWorkflowArgs{NamespaceName: queue, NamespaceId: "fixture-id", DeploymentName: "demo"}
			if scenario == "duplicate" || scenario == "summary" || scenario == "provision_duplicate" {
				params.State = &deploy.WorkerDeploymentLocalState{Versions: map[string]*deploy.WorkerDeploymentVersionSummary{"demo.build": {Version: "demo.build", CreateRequestId: "request-1", CreateTime: timestamppb.New(time.Unix(123, 0))}}}
			}
			var plan *batchPlan
			if batch {
				plan = newBatchPlan(scenario, params)
			}
			var accepted int64
			var responded bool
			var starts, memos int
			group := &compute.ComputeConfigScalingGroup{Provider: &compute.ComputeProvider{Type: "fixture"}, RegionIds: []string{"west", "east"}, TaskQueueTypes: []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY}, Scaler: &compute.ComputeScaler{Type: "fixed"}}
			summary := &compute.ComputeConfigSummary{ScalingGroups: map[string]*compute.ComputeConfigScalingGroupSummary{"primary": {ProviderType: "reported", RegionIds: []string{"east"}, TaskQueueTypes: group.TaskQueueTypes}}}
			if scenario == "provision_nil" {
				summary = nil
			}
			external := &deployment.WorkerDeploymentVersion{DeploymentName: "demo", BuildId: "build"}
			opts := workflow.RegisterOptions{Name: WorkerDeploymentWorkflowType}
			var runner any = parent
			var initial proto.Message = params
			if child {
				require.NotNil(t, captured)
				plan.syncArgs = captured
				opts.Name = WorkerDeploymentVersionWorkflowType
				runner = func(ctx workflow.Context, args *deploy.WorkerDeploymentVersionWorkflowArgs) error {
					return VersionWorkflow(ctx, func() DeploymentWorkflowVersion { return VersionDataRevisionNumber }, func() time.Duration { return 5 * time.Minute }, func() time.Duration { return 3 * time.Minute }, args)
				}
				initial = plan.versionInput()
			}
			w.RegisterWorkflowWithOptions(runner, opts)
			require.NoError(t, w.Start())
			defer w.Stop()
			input, err := dc.ToPayloads(initial)
			require.NoError(t, err)
			typ := &common.WorkflowType{Name: opts.Name}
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
					create := &deploy.CreateWorkerDeploymentVersionArgs{Identity: "mock", Version: "demo.build", RequestId: "request-1"}
					if provision {
						create.ComputeConfig = &compute.ComputeConfig{ScalingGroups: map[string]*compute.ComputeConfigScalingGroup{"primary": group}}
					}
					args, err := dc.ToPayloads(create)
					require.NoError(t, err)
					method := CreateWorkerDeploymentVersion
					if batch {
						method = SetRampingVersion
						args, err = dc.ToPayloads(plan.update)
						require.NoError(t, err)
					}
					if child {
						method = SyncVersionState
						args, err = dc.ToPayloads(captured)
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
							if scenario == "async_set" {
								captured = plan.syncArgs
							}
						} else if provision {
							switch starts {
							case 0:
								require.Equal(t, "UpdateWorkerControllerInstanceFromDeployment", a.ActivityType.Name)
								var input deploy.UpdateWorkerControllerInstanceInput
								require.NoError(t, dc.FromPayloads(a.Input, &input))
								require.True(t, proto.Equal(&input, &deploy.UpdateWorkerControllerInstanceInput{Version: external, Identity: "mock", UpsertScalingGroups: map[string]*compute.ComputeConfigScalingGroupUpdate{"primary": {ScalingGroup: group}}}))
								activityFailed = scenario == "provision_update_failed"
								if !activityFailed && summary != nil {
									result, err = dc.ToPayloads(summary)
									require.NoError(t, err)
								}
							case 1:
								require.Equal(t, "StartWorkerDeploymentVersionWorkflow", a.ActivityType.Name)
								var req deploy.StartWorkerDeploymentVersionRequest
								require.NoError(t, dc.FromPayloads(a.Input, &req))
								require.True(t, proto.Equal(&req, &deploy.StartWorkerDeploymentVersionRequest{DeploymentName: "demo", BuildId: "build", RequestId: "request-1", Identity: "mock", ComputeConfig: summary}))
								activityFailed = fail
							case 2:
								require.Equal(t, "DeleteWorkerControllerInstanceFromDeployment", a.ActivityType.Name)
								var cleanup deploy.DeleteWorkerControllerInstanceInput
								require.NoError(t, dc.FromPayloads(a.Input, &cleanup))
								require.True(t, proto.Equal(&cleanup, &deploy.DeleteWorkerControllerInstanceInput{Version: external, Identity: "mock"}))
								activityFailed = scenario == "provision_cleanup_failed"
							default:
								t.Fatal("unexpected provisioning activity")
							}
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
					case enums.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION:
						require.True(t, child && responded && !plan.signaled)
						plan.signaled = true
						a := cmd.GetSignalExternalWorkflowExecutionCommandAttributes()
						require.Equal(t, PropagationCompleteSignal, a.SignalName)
						require.Equal(t, GenerateDeploymentWorkflowID("demo"), a.Execution.WorkflowId)
						var done deploy.PropagationCompletionInfo
						require.NoError(t, dc.FromPayloads(a.Input, &done))
						require.Equal(t, "build", done.BuildId)
						require.EqualValues(t, 8, done.RevisionNumber)
						e := event(hist, enums.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED)
						e.Attributes = &h.HistoryEvent_SignalExternalWorkflowExecutionInitiatedEventAttributes{SignalExternalWorkflowExecutionInitiatedEventAttributes: &h.SignalExternalWorkflowExecutionInitiatedEventAttributes{WorkflowTaskCompletedEventId: completed, Namespace: a.Namespace, WorkflowExecution: a.Execution, SignalName: a.SignalName, Input: a.Input, Control: a.Control, Header: a.Header}}
						f := event(hist, enums.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED)
						f.Attributes = &h.HistoryEvent_ExternalWorkflowExecutionSignaledEventAttributes{ExternalWorkflowExecutionSignaledEventAttributes: &h.ExternalWorkflowExecutionSignaledEventAttributes{InitiatedEventId: e.EventId, Namespace: a.Namespace, WorkflowExecution: a.Execution, Control: a.Control}}
					case enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION:
						a := cmd.GetContinueAsNewWorkflowExecutionCommandAttributes()
						if child {
							require.True(t, plan.signaled)
							require.Equal(t, len(plan.want), starts)
							var next deploy.WorkerDeploymentVersionWorkflowArgs
							require.NoError(t, dc.FromPayloads(a.Input, &next))
							require.True(t, proto.Equal(initial, &next), "continued state differs: %v / %v", initial, &next)
						} else {
							var next deploy.WorkerDeploymentWorkflowArgs
							require.NoError(t, dc.FromPayloads(a.Input, &next))
							if batch {
								require.True(t, responded)
								plan.verify(t, &next, starts, memos, fail)
							} else if provision {
								require.True(t, responded)
								require.Equal(t, map[string]int{"provision_ok": 2, "provision_nil": 2, "provision_update_failed": 1, "provision_start_failed": 3, "provision_cleanup_failed": 3, "provision_duplicate": 0}[scenario], starts)
								if fail {
									require.Empty(t, next.State.Versions)
									require.Equal(t, 1, memos)
								} else {
									v := next.State.Versions["demo.build"]
									require.Equal(t, "request-1", v.CreateRequestId)
									if scenario != "provision_duplicate" {
										require.True(t, proto.Equal(summary, v.ComputeConfig))
										require.Equal(t, 2, memos)
									} else {
										require.Equal(t, 1, memos)
									}
								}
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
					r.RegisterWorkflowWithOptions(runner, opts)
					require.NoError(t, r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
					return
				}
				if scheduled != 0 {
					e := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
					e.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: scheduled, Attempt: 1}}
					if scenario == "failed" || activityFailed {
						f := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED)
						f.Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: scheduled, StartedEventId: e.EventId, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE, Failure: &failure.Failure{Message: "mock limit", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "TooManyDeployments", NonRetryable: true}}}}}
						if provision && starts == 3 {
							f.GetActivityTaskFailedEventAttributes().Failure.Message = "cleanup refused"
						}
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
	syncArgs *deploy.SyncVersionStateUpdateArgs
	signaled bool
	checks   []map[string]int64
	mode     string
	update   *deploy.SetRampingVersionArgs
	want     []string
	index    int
	batch    int
	pending  map[string]int64
}

const batchDescribe = "DescribeVersionFromWorkerDeployment"
const batchSync = "SyncDeploymentVersionUserDataFromWorkerDeployment"
const batchWait = "CheckUnversionedRampUserDataPropagation"

func newBatchPlan(mode string, p *deploy.WorkerDeploymentWorkflowArgs) *batchPlan {
	r := &deployment.RoutingConfig{CurrentVersion: "demo.build", RevisionNumber: 7}
	p.State = &deploy.WorkerDeploymentLocalState{RoutingConfig: r, SyncBatchSize: 2, CreateTime: timestamppb.New(time.Unix(11, 0)), ConflictToken: []byte("existing")}
	update := &deploy.SetRampingVersionArgs{Identity: "fixture", Version: "__unversioned__", Percentage: 37.5, ConflictToken: []byte("existing")}
	if mode == "batch_clear" || mode == "batch_change" || mode == "async_change" || mode == "async_clear" || mode == "async_identity" {
		r.RampingVersion = "__unversioned__"
		r.RampingVersionPercentage = 25
		r.RampingVersionChangedTime = timestamppb.New(time.Unix(22, 0))
		if mode == "batch_clear" || mode == "async_clear" {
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
	if strings.HasPrefix(mode, "async_") {
		r.CurrentVersionChangedTime = timestamppb.New(time.Unix(17, 0))
		p.State.Versions = map[string]*deploy.WorkerDeploymentVersionSummary{"demo.build": {Version: "demo.build", CreateTime: p.State.CreateTime, FirstActivationTime: r.CurrentVersionChangedTime, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT}}
		p.State.PropagatingRevisions = map[string]*deploy.PropagatingRevisions{"build": {RevisionNumbers: []int64{7}}}
		want = []string{"SyncWorkerDeploymentVersion"}
		if mode == "async_identity" {
			update.Percentage = 25
			want = nil
		}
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
	case "SyncWorkerDeploymentVersion":
		var req deploy.SyncVersionStateActivityArgs
		require.NoError(t, dc.FromPayloads(input, &req))
		require.Equal(t, "demo", req.DeploymentName)
		require.Equal(t, "demo.build", req.Version)
		require.Equal(t, "SyncWorkerDeploymentVersion-8", req.RequestId)
		p.syncArgs = req.UpdateArgs
		r := req.UpdateArgs.RoutingConfig
		require.EqualValues(t, 8, r.RevisionNumber)
		require.Equal(t, p.update.Version, r.RampingVersion)
		require.Nil(t, r.RampingDeploymentVersion)
		require.Equal(t, "build", r.CurrentDeploymentVersion.BuildId)
		require.Equal(t, p.update.Percentage, req.UpdateArgs.RampPercentage)
		if p.mode == "async_clear" {
			require.Nil(t, req.UpdateArgs.RampingSinceTime)
		} else if p.mode == "async_change" {
			require.EqualValues(t, 22, req.UpdateArgs.RampingSinceTime.Seconds)
		}
		result = &deploy.SyncVersionStateActivityResult{Summary: &deploy.WorkerDeploymentVersionSummary{Version: req.Version, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, CreateTime: req.UpdateArgs.RoutingUpdateTime}}
	case versionWrite, versionCheck:
		return p.propagate(t, name, input)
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
	rev := int64(7)
	if strings.HasPrefix(p.mode, "async_") {
		want := []int64{7}
		if !failed && starts > 0 {
			rev++
			want = append(want, rev)
		}
		require.Equal(t, want, next.State.PropagatingRevisions["build"].RevisionNumbers)
	}
	require.Equal(t, rev, next.State.RoutingConfig.RevisionNumber)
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

const versionWrite = "SyncDeploymentVersionUserData"
const versionCheck = "CheckWorkerDeploymentUserDataPropagation"

func (p *batchPlan) versionInput() *deploy.WorkerDeploymentVersionWorkflowArgs {
	since := p.syncArgs.RoutingConfig.CurrentVersionChangedTime
	v := &deploy.VersionLocalState{Version: &deploy.WorkerDeploymentVersion{DeploymentName: "demo", BuildId: "build"}, CreateTime: timestamppb.New(time.Unix(11, 0)), FirstActivationTime: since, CurrentSinceTime: since, LastCurrentTime: since, RoutingUpdateTime: since, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, RevisionNumber: 4, SyncBatchSize: 2, TaskQueueFamilies: map[string]*deploy.VersionLocalState_TaskQueueFamilyData{}}
	for _, name := range []string{"z", "m", "a"} {
		v.TaskQueueFamilies[name] = &deploy.VersionLocalState_TaskQueueFamilyData{TaskQueues: map[int32]*deploy.TaskQueueVersionData{2: {}, 1: {}}}
	}
	p.want = []string{versionWrite, versionWrite, versionCheck, versionCheck}
	p.checks = []map[string]int64{{"a": 11, "m": 12}, {"z": 13}}
	switch p.mode {
	case "version_empty":
		v.TaskQueueFamilies = nil
		p.want = nil
	case "version_zero":
		v.SyncBatchSize = 0
		p.want = []string{versionWrite, versionCheck, versionCheck, versionCheck, versionCheck}
		p.checks = []map[string]int64{{}, {"a": 11}, {"m": 12}, {"z": 13}}
	case "version_write_error":
		p.want = p.want[:3]
		p.checks = p.checks[1:]
	case "version_wait_error":
		p.want = p.want[:3]
	}
	return &deploy.WorkerDeploymentVersionWorkflowArgs{NamespaceName: queue, NamespaceId: "fixture-id", VersionState: v}
}

func (p *batchPlan) propagate(t *testing.T, name string, input *common.Payloads) (*common.Payloads, bool) {
	dc := sdk.PreferProtoDataConverter
	if name == versionCheck {
		var req deploy.CheckWorkerDeploymentUserDataPropagationRequest
		require.NoError(t, dc.FromPayloads(input, &req))
		require.True(t, proto.Equal(&req, &deploy.CheckWorkerDeploymentUserDataPropagationRequest{TaskQueueMaxVersions: p.checks[0]}))
		p.checks = p.checks[1:]
		return nil, p.mode == "version_wait_error"
	}
	var req deploy.SyncDeploymentVersionUserDataRequest
	require.NoError(t, dc.FromPayloads(input, &req))
	require.True(t, proto.Equal(req.UpdateRoutingConfig, p.syncArgs.RoutingConfig))
	require.EqualValues(t, 4, req.UpsertVersionData.RevisionNumber)
	require.Equal(t, enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, req.UpsertVersionData.Status)
	want := []string{"a", "m", "z"}
	if p.mode != "version_zero" {
		if p.index == 1 {
			want = want[:2]
		} else {
			want = want[2:]
		}
	}
	require.Len(t, req.Sync, len(want))
	maxima := map[string]int64{}
	for i, entry := range req.Sync {
		require.Equal(t, want[i], entry.Name)
		require.Equal(t, []enums.TaskQueueType{1, 2}, entry.Types)
		maxima[entry.Name] = map[string]int64{"a": 11, "m": 12, "z": 13}[entry.Name]
	}
	if p.mode == "version_write_error" && p.index == 1 {
		return nil, true
	}
	out, err := dc.ToPayloads(&deploy.SyncDeploymentVersionUserDataResponse{TaskQueueMaxVersions: maxima})
	require.NoError(t, err)
	return out, false
}
