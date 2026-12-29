package restorenamespace

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	h "go.temporal.io/api/history/v1"
	ns "go.temporal.io/api/namespace/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const queue = "fixture"

func fixtureFile(name string) string { return filepath.Join(os.Getenv("RESTORE_DIR"), name) }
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

func TestRestoreCommands(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	cases := []string{"success", "refresh_failed", "complete_failed", "empty_stats", "retried"}
	for _, scenario := range cases {
		t.Run(scenario, func(t *testing.T) {
			service := &mockService{tasks: make(chan *ws.PollWorkflowTaskQueueResponse, 1), done: make(chan *ws.RespondWorkflowTaskCompletedRequest, 1), failed: make(chan string, 1)}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			ws.RegisterWorkflowServiceServer(server, service)
			go server.Serve(listener)
			defer server.Stop()
			cli, err := client.Dial(client.Options{HostPort: listener.Addr().String(), Namespace: queue})
			require.NoError(t, err)
			defer cli.Close()
			w := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true})

			params := RestoreJobInput{NamespaceID: "fixture-id", RestoreID: "restore-id", RestoreVersion: 9007199254740993}
			stats := RefreshStats{TotalEstimate: 101, ProcessedCount: 99, SkippedCount: 2, RefreshStartTime: time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)}
			if scenario == "empty_stats" {
				stats = RefreshStats{}
			}
			w.RegisterWorkflowWithOptions(RestoreNamespaceWorkflow, workflow.RegisterOptions{Name: WorkflowName})
			require.NoError(t, w.Start())
			defer w.Stop()
			dc := converter.GetDefaultDataConverter()
			input, err := dc.ToPayloads(params)
			require.NoError(t, err)
			typ := &common.WorkflowType{Name: WorkflowName}
			exec := &common.WorkflowExecution{WorkflowId: "execution-fixture", RunId: firstRun}
			q := &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}
			hist := &h.History{}
			start := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
			start.Attributes = &h.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &h.WorkflowExecutionStartedEventAttributes{WorkflowType: typ, TaskQueue: q, Input: input, OriginalExecutionRunId: exec.RunId, WorkflowTaskTimeout: durationpb.New(10 * time.Second)}}
			var pending []int64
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
				finished := false
				expected := [][]enums.CommandType{{enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK}, {enums.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES, enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK}, {enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}}
				if scenario == "refresh_failed" {
					expected[1] = []enums.CommandType{enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION}
				}
				if scenario == "complete_failed" {
					expected[2] = []enums.CommandType{enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION}
				}
				require.Len(t, reply.Commands, len(expected[turn]))
				for i, c := range reply.Commands {
					require.Equal(t, expected[turn][i], c.CommandType)
				}
				for _, cmd := range reply.Commands {
					t.Logf("%s %v", key, cmd.CommandType)
					switch cmd.CommandType {
					case enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK:
						a := cmd.GetScheduleActivityTaskCommandAttributes()
						require.Equal(t, []string{RefreshExecutionsActivityName, CompleteRestoreActivityName}[turn], a.ActivityType.Name)
						require.True(t, proto.Equal(input, a.Input))
						e := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
						pending = append(pending, e.EventId)
						e.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input, HeartbeatTimeout: a.HeartbeatTimeout, StartToCloseTimeout: a.StartToCloseTimeout, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES:
						a := cmd.GetModifyWorkflowPropertiesCommandAttributes()
						want, err := dc.ToPayload(stats)
						require.NoError(t, err)
						require.True(t, proto.Equal(want, a.UpsertedMemo.Fields[StatsMemoKey]))
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED)
						e.Attributes = &h.HistoryEvent_WorkflowPropertiesModifiedEventAttributes{WorkflowPropertiesModifiedEventAttributes: &h.WorkflowPropertiesModifiedEventAttributes{WorkflowTaskCompletedEventId: completed, UpsertedMemo: a.UpsertedMemo}}
					case enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION:
						a := cmd.GetCompleteWorkflowExecutionCommandAttributes()
						want, err := dc.ToPayloads(stats)
						require.NoError(t, err)
						require.True(t, proto.Equal(want, a.Result))
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
						e.Attributes = &h.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &h.WorkflowExecutionCompletedEventAttributes{Result: a.Result, WorkflowTaskCompletedEventId: completed}}
						finished = true
					case enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION:
						a := cmd.GetFailWorkflowExecutionCommandAttributes()
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED)
						e.Attributes = &h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &h.WorkflowExecutionFailedEventAttributes{Failure: a.Failure, WorkflowTaskCompletedEventId: completed}}
						finished = true
					default:
						t.Fatalf("unexpected command %s", cmd)
					}
				}
				if finished {
					require.Empty(t, pending)
					saveFixture(t, scenario+".pb", hist)
					r := worker.NewWorkflowReplayer()
					r.RegisterWorkflowWithOptions(RestoreNamespaceWorkflow, workflow.RegisterOptions{Name: WorkflowName})
					require.NoError(t, r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
					return
				}
				require.NotEmpty(t, pending)
				scheduled := pending[len(pending)-1]
				pending = pending[:len(pending)-1]
				e := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
				e.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: scheduled, Attempt: 1}}
				if scenario == "retried" {
					e.GetActivityTaskStartedEventAttributes().Attempt = 3
				}
				if (turn == 0 && scenario == "refresh_failed") || (turn == 1 && scenario == "complete_failed") {
					f := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED)
					f.Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: scheduled, StartedEventId: e.EventId, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE, Failure: &failure.Failure{Message: "restore superseded", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "NamespaceRestoreStopped", NonRetryable: true}}}}}
				} else {
					var out *common.Payloads
					if turn == 0 {
						out, err = dc.ToPayloads(stats)
					}
					require.NoError(t, err)
					f := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
					f.Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: scheduled, StartedEventId: e.EventId, Result: out}}
				}
			}
			t.Fatal("workflow did not close")
		})
	}
}
