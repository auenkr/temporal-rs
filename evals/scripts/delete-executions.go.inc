package deleteexecutions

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
	query "go.temporal.io/api/query/v1"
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

func fixtureFile(name string) string { return filepath.Join(os.Getenv("EXECUTIONS_DIR"), name) }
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

type pageFixture struct{ target int }

func (m *pageFixture) GetNextPageTokenActivity(_ context.Context, p GetNextPageTokenParams) ([]byte, error) {
	n := 1
	if len(p.NextPageToken) > 0 {
		n = int(p.NextPageToken[0]) + 1
	}
	if n >= m.target {
		return nil, nil
	}
	return []byte{byte(n), 0, 255}, nil
}

const firstRun = "11111111-2222-4333-8444-555555555555"

func readExecution(t *testing.T, name string, msg proto.Message) {
	t.Helper()
	data, err := os.ReadFile(fixtureFile(name))
	require.NoError(t, err)
	require.NoError(t, proto.Unmarshal(data, msg))
}

// The source reply comes from a pinned Go workflow task or Rust processing that task.
// Decode only to check invariants. The successor receives the original payloads.
func handoff(t *testing.T, source string, start *h.WorkflowExecutionStartedEventAttributes, exec *common.WorkflowExecution) {
	t.Helper()
	var first h.History
	readExecution(t, "continue_run.pb", &first)
	closed := first.Events[len(first.Events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes()
	require.NotNil(t, closed)
	require.NotEmpty(t, closed.NewExecutionRunId)
	require.NotEqual(t, firstRun, closed.NewExecutionRunId)
	var reply ws.RespondWorkflowTaskCompletedRequest
	readExecution(t, "continue_run-2."+source, &reply)
	require.Len(t, reply.Commands, 1)
	next := reply.Commands[0].GetContinueAsNewWorkflowExecutionCommandAttributes()
	require.NotNil(t, next)
	require.Equal(t, WorkflowName, next.WorkflowType.Name)
	require.Equal(t, queue, next.TaskQueue.Name)
	var params DeleteExecutionsParams
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(next.Input, &params))
	want := DeleteExecutionsParams{Namespace: "retired", NamespaceID: "fixture-id", TotalExecutionsCount: 50,
		PreviousSuccessCount: 16, PreviousErrorCount: 2, ContinueAsNewCount: 1, NextPageToken: []byte{2, 0, 255},
		FirstRunStartTime: first.Events[2].EventTime.AsTime().UTC()}
	want.Config.PagesPerExecution = 2
	want.Config.ApplyDefaults()
	require.Equal(t, want, params)
	exec.RunId = closed.NewExecutionRunId
	start.OriginalExecutionRunId = exec.RunId
	start.FirstExecutionRunId = firstRun
	start.ContinuedExecutionRunId = firstRun
	start.WorkflowType = next.WorkflowType
	start.TaskQueue = next.TaskQueue
	start.WorkflowTaskTimeout = next.WorkflowTaskTimeout
	start.WorkflowRunTimeout = next.WorkflowRunTimeout
	start.Header = next.Header
	start.Input = next.Input
	t.Logf("%s handoff cursor=%x success=%d errors=%d count=%d", source, params.NextPageToken, params.PreviousSuccessCount, params.PreviousErrorCount, params.ContinueAsNewCount)
}

func TestExecutionCommands(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	cases := []string{"single", "parallel", "continue_run", "resumed", "failed", "invalid"}
	source := os.Getenv("CONTINUATION_SOURCE")
	if source != "" {
		require.Contains(t, []string{"go", "rust"}, source)
		cases = []string{"chain_" + source}
	}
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

			pages := &pageFixture{target: 1}
			params := DeleteExecutionsParams{Namespace: "retired", NamespaceID: "fixture-id", TotalExecutionsCount: 50}
			switch scenario {
			case "chain_go", "chain_rust":
				pages.target = 4
			case "parallel":
				pages.target = 3
				params.Config.ConcurrentDeleteExecutionsActivities = 2
			case "continue_run":
				pages.target = 4
				params.Config.PagesPerExecution = 2
			case "resumed":
				pages.target = 4
				params.NextPageToken = []byte{2, 0, 255}
				params.PreviousSuccessCount = 16
				params.PreviousErrorCount = 2
				params.ContinueAsNewCount = 1
				params.FirstRunStartTime = time.Now().UTC().Add(-10 * time.Second).Truncate(time.Second)
			case "invalid":
				params.NamespaceID = ""
			}
			w.RegisterWorkflowWithOptions(DeleteExecutionsWorkflow, workflow.RegisterOptions{Name: WorkflowName})
			w.RegisterActivity(pages)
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
			if source != "" {
				handoff(t, source, start.GetWorkflowExecutionStartedEventAttributes(), exec)
			}
			var cursors [][]byte
			var pending []int64
			var previous int64
			for turn := 0; turn < 7; turn++ {
				schedule(hist)
				started := int64(len(hist.Events))
				task := &ws.PollWorkflowTaskQueueResponse{TaskToken: []byte("fixture"), WorkflowExecution: exec, WorkflowType: typ, History: hist, StartedEventId: started, PreviousStartedEventId: previous, Attempt: 1, WorkflowExecutionTaskQueue: q}
				if (scenario == "resumed" || source != "") && turn == 1 {
					task.Queries = map[string]*query.WorkflowQuery{"progress": {QueryType: StatsQuery}}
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
				finished := false
				for _, cmd := range reply.Commands {
					t.Logf("%s %v", key, cmd.CommandType)
					switch cmd.CommandType {
					case enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK:
						a := cmd.GetScheduleActivityTaskCommandAttributes()
						require.Equal(t, "DeleteExecutionsActivity", a.ActivityType.Name)
						var page DeleteExecutionsActivityParams
						require.NoError(t, dc.FromPayloads(a.Input, &page))
						cursors = append(cursors, page.NextPageToken)
						e := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
						pending = append(pending, e.EventId)
						e.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input, HeartbeatTimeout: a.HeartbeatTimeout, StartToCloseTimeout: a.StartToCloseTimeout, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_RECORD_MARKER:
						a := cmd.GetRecordMarkerCommandAttributes()
						require.Equal(t, "LocalActivity", a.MarkerName)
						e := event(hist, enums.EVENT_TYPE_MARKER_RECORDED)
						e.Attributes = &h.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &h.MarkerRecordedEventAttributes{MarkerName: a.MarkerName, Details: a.Details, Failure: a.Failure, WorkflowTaskCompletedEventId: completed}}
					case enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION:
						a := cmd.GetCompleteWorkflowExecutionCommandAttributes()
						var result DeleteExecutionsResult
						require.NoError(t, dc.FromPayloads(a.Result, &result))
						multiplier := map[string]int{"single": 1, "parallel": 3, "resumed": 4, "chain_go": 4, "chain_rust": 4}[scenario]
						require.Positive(t, multiplier)
						require.Equal(t, DeleteExecutionsResult{SuccessCount: 8 * multiplier, ErrorCount: multiplier}, result)
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
						e.Attributes = &h.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &h.WorkflowExecutionCompletedEventAttributes{Result: a.Result, WorkflowTaskCompletedEventId: completed}}
						finished = true
					case enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION:
						require.Equal(t, "continue_run", scenario)
						a := cmd.GetContinueAsNewWorkflowExecutionCommandAttributes()
						var next DeleteExecutionsParams
						require.NoError(t, dc.FromPayloads(a.Input, &next))
						require.Equal(t, []byte{2, 0, 255}, next.NextPageToken)
						require.Equal(t, 16, next.PreviousSuccessCount)
						require.Equal(t, 2, next.PreviousErrorCount)
						require.Equal(t, 1, next.ContinueAsNewCount)
						require.False(t, next.FirstRunStartTime.IsZero())
						e := event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW)
						e.Attributes = &h.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes{WorkflowExecutionContinuedAsNewEventAttributes: &h.WorkflowExecutionContinuedAsNewEventAttributes{WorkflowType: typ, Input: a.Input, WorkflowTaskCompletedEventId: completed, NewExecutionRunId: "22222222-2222-4333-8444-555555555555"}}
						finished = true
					case enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION:
						require.Contains(t, []string{"invalid", "failed"}, scenario)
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
					if scenario == "continue_run" {
						require.Equal(t, [][]byte{nil, {1, 0, 255}}, cursors)
					}
					if source != "" {
						require.Equal(t, [][]byte{{2, 0, 255}, {3, 0, 255}}, cursors)
					}
					saveFixture(t, scenario+".pb", hist)
					r := worker.NewWorkflowReplayer()
					r.RegisterWorkflowWithOptions(DeleteExecutionsWorkflow, workflow.RegisterOptions{Name: WorkflowName})
					require.NoError(t, r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
					return
				}
				require.NotEmpty(t, pending)
				if scenario == "parallel" && turn < 2 {
					require.Len(t, pending, 2)
				}
				scheduled := pending[len(pending)-1]
				pending = pending[:len(pending)-1]
				e := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
				e.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: scheduled, Attempt: 1}}
				if scenario == "failed" {
					f := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED)
					f.Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: scheduled, StartedEventId: e.EventId, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE, Failure: &failure.Failure{Message: "mock page failure", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Fixture", NonRetryable: true}}}}}
				} else {
					out, err := dc.ToPayloads(DeleteExecutionsActivityResult{SuccessCount: 8, ErrorCount: 1})
					require.NoError(t, err)
					f := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
					f.Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: scheduled, StartedEventId: e.EventId, Result: out}}
				}
			}
			t.Fatal("workflow did not close")
		})
	}
}
