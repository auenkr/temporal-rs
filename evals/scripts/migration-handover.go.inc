package migration

import (
	"fmt"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	h "go.temporal.io/api/history/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
	"net"
	"os"
	"testing"
	"time"
)

// Workflow tasks only. All activity outcomes are fabricated below.
func TestOfflineHandover(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	service := &fixtureService{tasks: make(chan *ws.PollWorkflowTaskQueueResponse, 1), done: make(chan *ws.RespondWorkflowTaskCompletedRequest, 1), failed: make(chan string, 1)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	ws.RegisterWorkflowServiceServer(server, service)
	go server.Serve(listener)
	defer server.Stop()
	cli, err := client.Dial(client.Options{HostPort: listener.Addr().String(), Namespace: fixtureNamespace})
	require.NoError(t, err)
	defer cli.Close()
	w := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true})

	w.RegisterWorkflowWithOptions(NamespaceHandoverWorkflow, workflow.RegisterOptions{Name: namespaceHandoverWorkflowName})
	w.RegisterWorkflowWithOptions(NamespaceHandoverWorkflowV2, workflow.RegisterOptions{Name: namespaceHandoverWorkflowV2Name})
	require.NoError(t, w.Start())
	defer w.Stop()
	dc := converter.GetDefaultDataConverter()
	encode := func(v any) *common.Payloads { p, err := dc.ToPayloads(v); require.NoError(t, err); return p }
	for v, typ := range []string{namespaceHandoverWorkflowName, namespaceHandoverWorkflowV2Name} {
		for i, mode := range []string{"namespace", "remote", "timeout", "low", "high", "lag", "write", "double", "active", "reset", "cancel", "telemetry"} {
			key := fmt.Sprintf("v%d-%s", v+1, mode)
			t.Log(key)
			exec := &common.WorkflowExecution{WorkflowId: key, RunId: fmt.Sprintf("11111111-2222-4333-8444-%012d", 100*v+i+1)}
			q := &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}
			wt := &common.WorkflowType{Name: typ}
			params := NamespaceHandoverParams{Namespace: "tenant", RemoteCluster: "west", AllowedLaggingSeconds: 12, AllowedLaggingTasks: 89, HandoverTimeoutSeconds: 17}
			var timeout *durationpb.Duration
			switch mode {
			case "namespace":
				params.Namespace = ""
			case "remote":
				params.RemoteCluster = ""
			case "timeout":
				timeout = durationpb.New(time.Hour)
			case "low":
				params.AllowedLaggingSeconds = -1
			case "high":
				params.AllowedLaggingSeconds = 121
				params.HandoverTimeoutSeconds = 91
			}
			invalid := mode == "namespace" || mode == "remote" || mode == "timeout" && v == 1
			hist := &h.History{}
			event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED).Attributes = &h.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &h.WorkflowExecutionStartedEventAttributes{WorkflowType: wt, TaskQueue: q, Input: encode(params), OriginalExecutionRunId: exec.RunId, FirstExecutionRunId: exec.RunId, WorkflowRunTimeout: timeout, WorkflowTaskTimeout: durationpb.New(10 * time.Second)}}
			var prev, writeID int64
			stage := 0
			done := false
			var trace []string
			for !done && stage < 14 {
				schedule(hist)
				name := fmt.Sprintf("%s-%d", key, stage)
				stage++
				task := &ws.PollWorkflowTaskQueueResponse{TaskToken: []byte(name), WorkflowExecution: exec, WorkflowType: wt, History: hist, StartedEventId: int64(len(hist.Events)), PreviousStartedEventId: prev, Attempt: 1, WorkflowExecutionTaskQueue: q}
				prev = task.StartedEventId
				saveFixture(t, name+".task", task)
				service.tasks <- task
				var reply *ws.RespondWorkflowTaskCompletedRequest
				select {
				case reply = <-service.done:
					require.Equal(t, task.TaskToken, reply.TaskToken)
				case msg := <-service.failed:
					t.Fatal(msg)
				case <-time.After(20 * time.Second):
					t.Fatal(name)
				}
				saveFixture(t, name+".go", reply)
				completed := completeTask(hist)
				require.NotEmpty(t, reply.Commands)
				for index, c := range reply.Commands {
					switch c.CommandType {
					case enums.COMMAND_TYPE_RECORD_MARKER:
						m := c.GetRecordMarkerCommandAttributes()
						require.Equal(t, "Version", m.MarkerName)
						event(hist, enums.EVENT_TYPE_MARKER_RECORDED).Attributes = &h.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &h.MarkerRecordedEventAttributes{MarkerName: m.MarkerName, Details: m.Details, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES:
						up := c.GetUpsertWorkflowSearchAttributesCommandAttributes()
						event(hist, enums.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES).Attributes = &h.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &h.UpsertWorkflowSearchAttributesEventAttributes{SearchAttributes: up.SearchAttributes, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK:
						require.Equal(t, "cancel", mode)
						require.Positive(t, writeID)
						event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED).Attributes = &h.HistoryEvent_ActivityTaskCancelRequestedEventAttributes{ActivityTaskCancelRequestedEventAttributes: &h.ActivityTaskCancelRequestedEventAttributes{ScheduledEventId: writeID, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK:
						require.Equal(t, len(reply.Commands)-1, index)
						a := c.GetScheduleActivityTaskCommandAttributes()
						label := a.ActivityType.Name
						var result *common.Payloads
						switch label {
						case "EmitNamespaceMigrationWorkflowLifecycle":
							var in struct{ Phase, Status, ErrorMessage string }
							require.NoError(t, dc.FromPayloads(a.Input, &in))
							if in.Phase == "namespace_handover_started" {
								label = "start"
							} else {
								require.Equal(t, "namespace_handover_finished", in.Phase)
								label = "finish"
								switch mode {
								case "lag", "write", "active", "reset", "double":
									require.Equal(t, "failed", in.Status)
									if mode == "double" {
										require.Contains(t, in.ErrorMessage, "denied drain")
									}
								case "cancel":
									require.Equal(t, "canceled", in.Status)
								default:
									require.Equal(t, "succeeded", in.Status)
								}
							}
						case "GetMetadata":
							result = encode(MetadataResponse{ShardCount: 4, NamespaceID: "fixture"})
						case "GetMaxReplicationTaskIDs":
							result = encode(ReplicationStatus{MaxReplicationTaskIds: map[int32]int64{1: 100, 3: 9007199254740993}})
						case "WaitReplication":
							var in WaitReplicationRequest
							require.NoError(t, dc.FromPayloads(a.Input, &in))
							require.Equal(t, time.Duration(min(120, max(5, params.AllowedLaggingSeconds)))*time.Second, in.AllowedLagging)
							require.Equal(t, int64(9007199254740993), in.WaitForTaskIds[3])
							label = "lag"
						case "UpdateNamespaceState":
							var in updateStateRequest
							require.NoError(t, dc.FromPayloads(a.Input, &in))
							if in.NewState == enums.REPLICATION_STATE_HANDOVER {
								label = "write"
							} else {
								require.Equal(t, enums.REPLICATION_STATE_NORMAL, in.NewState)
								label = "reset"
								require.Nil(t, a.RetryPolicy)
							}
						case "WaitHandover":
							label = "drain"
							require.Equal(t, time.Duration(min(30, params.HandoverTimeoutSeconds))*time.Second, a.StartToCloseTimeout.AsDuration())
							require.Equal(t, int32(1), a.RetryPolicy.MaximumAttempts)
						case "UpdateActiveCluster":
							label = "active"
						default:
							t.Fatal(label)
						}
						trace = append(trace, label)
						s := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
						s.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input, StartToCloseTimeout: a.StartToCloseTimeout, HeartbeatTimeout: a.HeartbeatTimeout, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: completed}}
						b := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
						b.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: s.EventId, Attempt: 1}}
						if mode == "cancel" && label == "write" {
							writeID = s.EventId
							event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED).Attributes = &h.HistoryEvent_WorkflowExecutionCancelRequestedEventAttributes{WorkflowExecutionCancelRequestedEventAttributes: &h.WorkflowExecutionCancelRequestedEventAttributes{Identity: "fixture"}}
						} else if label == mode || mode == "double" && (label == "drain" || label == "reset") || mode == "telemetry" && (label == "start" || label == "finish") {
							problem := &failure.Failure{Message: "denied " + label, FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Fixture", NonRetryable: true}}}
							event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED).Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId, Identity: "mock", Failure: problem, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE}}
						} else {
							event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId, Result: result}}
						}
					case enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION:
						require.False(t, invalid)
						require.Contains(t, []string{"timeout", "low", "high", "telemetry"}, mode)
						event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED).Attributes = &h.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &h.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: completed}}
						done = true
					case enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION:
						f := c.GetFailWorkflowExecutionCommandAttributes().Failure
						if invalid {
							require.True(t, f.GetApplicationFailureInfo().GetNonRetryable())
						} else {
							reason := mode
							if mode == "double" {
								reason = "drain"
							}
							require.Equal(t, "denied "+reason, f.GetCause().GetMessage())
						}
						event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED).Attributes = &h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &h.WorkflowExecutionFailedEventAttributes{WorkflowTaskCompletedEventId: completed, Failure: f}}
						done = true
					case enums.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION:
						require.Equal(t, "cancel", mode)
						event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED).Attributes = &h.HistoryEvent_WorkflowExecutionCanceledEventAttributes{WorkflowExecutionCanceledEventAttributes: &h.WorkflowExecutionCanceledEventAttributes{WorkflowTaskCompletedEventId: completed}}
						done = true
					default:
						t.Fatal(c)
					}
				}
			}
			require.True(t, done)
			if invalid {
				require.Empty(t, trace)
			} else {
				want := []string{"start", "GetMetadata", "GetMaxReplicationTaskIDs", "lag"}
				if mode != "lag" {
					want = append(want, "write")
					if mode != "write" && mode != "cancel" {
						want = append(want, "drain")
						if mode != "double" {
							want = append(want, "active")
						}
					}
					want = append(want, "reset")
				}
				require.Equal(t, append(want, "finish"), trace)
			}
			saveFixture(t, key+".pb", hist)
			r := worker.NewWorkflowReplayer()
			impl := NamespaceHandoverWorkflow
			if v == 1 {
				impl = NamespaceHandoverWorkflowV2
			}
			r.RegisterWorkflowWithOptions(impl, workflow.RegisterOptions{Name: typ})
			opts := worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: exec.WorkflowId, RunID: exec.RunId}}
			require.NoError(t, r.ReplayWorkflowHistoryWithOptions(log.NewSdkLogger(log.NewNoopLogger()), hist, opts))
			t.Logf("Go replay %s tasks=%d", key, stage)
		}
	}
}
