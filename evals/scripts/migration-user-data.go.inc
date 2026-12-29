package migration

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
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
const fixtureNamespace = "evals-migration-fixture"

func fixtureFile(name string) string { return filepath.Join(os.Getenv("RESULTS"), name) }
func saveFixture(t *testing.T, name string, msg proto.Message) {
	raw, err := proto.Marshal(msg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(fixtureFile(name), raw, 0600))
}

type fixtureService struct {
	ws.UnimplementedWorkflowServiceServer
	tasks  chan *ws.PollWorkflowTaskQueueResponse
	done   chan *ws.RespondWorkflowTaskCompletedRequest
	failed chan string
}

func (*fixtureService) GetSystemInfo(context.Context, *ws.GetSystemInfoRequest) (*ws.GetSystemInfoResponse, error) {
	return &ws.GetSystemInfoResponse{Capabilities: &ws.GetSystemInfoResponse_Capabilities{SdkMetadata: true}}, nil
}
func (*fixtureService) DescribeNamespace(context.Context, *ws.DescribeNamespaceRequest) (*ws.DescribeNamespaceResponse, error) {
	return &ws.DescribeNamespaceResponse{NamespaceInfo: &ns.NamespaceInfo{Name: fixtureNamespace, State: enums.NAMESPACE_STATE_REGISTERED}}, nil
}
func (s *fixtureService) PollWorkflowTaskQueue(ctx context.Context, r *ws.PollWorkflowTaskQueueRequest) (*ws.PollWorkflowTaskQueueResponse, error) {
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
func (s *fixtureService) RespondWorkflowTaskCompleted(ctx context.Context, r *ws.RespondWorkflowTaskCompletedRequest) (*ws.RespondWorkflowTaskCompletedResponse, error) {
	s.done <- r
	return &ws.RespondWorkflowTaskCompletedResponse{}, nil
}
func (s *fixtureService) RespondWorkflowTaskFailed(ctx context.Context, r *ws.RespondWorkflowTaskFailedRequest) (*ws.RespondWorkflowTaskFailedResponse, error) {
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

var paths = []string{"success", "seed-failed", "signal-failed"}

func TestUserDataCommands(t *testing.T) {
	for prefix, typ := range map[string]reflect.Type{"": reflect.TypeOf((*activities)(nil)), shardedActivityPrefix: reflect.TypeOf((*shardedActivities)(nil))} {
		var methods string
		for i := 0; i < typ.NumMethod(); i++ {
			methods += prefix + typ.Method(i).Name + "\n"
		}
		require.NoError(t, os.WriteFile(fixtureFile(prefix+"activities.txt"), []byte(methods), 0600))
	}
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
	w.RegisterWorkflowWithOptions(ForceTaskQueueUserDataReplicationWorkflow, workflow.RegisterOptions{Name: forceTaskQueueUserDataReplicationWorkflow})
	w.RegisterWorkflowWithOptions(shardedTaskQueueUserDataReplicationWorkflow, workflow.RegisterOptions{Name: shardedTaskQueueUserDataReplicationWorkflowName})
	require.NoError(t, w.Start())
	defer w.Stop()
	for i, typ := range []string{forceTaskQueueUserDataReplicationWorkflow, shardedTaskQueueUserDataReplicationWorkflowName} {
		for j, mode := range paths {
			key := fmt.Sprintf("%d-%s", i, mode)
			hist := &h.History{}
			parent := &common.WorkflowExecution{WorkflowId: "replication-parent", RunId: "99999999-2222-4333-8444-555555555555"}
			exec := &common.WorkflowExecution{WorkflowId: key, RunId: fmt.Sprintf("11111111-2222-4333-8444-%012d", i*10+j)}
			q := &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}
			wt := &common.WorkflowType{Name: typ}
			params := TaskQueueUserDataReplicationParamsWithNamespace{Namespace: "fixture-tenant", TaskQueueUserDataReplicationParams: TaskQueueUserDataReplicationParams{PageSize: 20 + j, RPS: 1 + float64(j)/2}}
			input, err := converter.GetDefaultDataConverter().ToPayloads(params)
			require.NoError(t, err)
			event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED).Attributes = &h.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &h.WorkflowExecutionStartedEventAttributes{WorkflowType: wt, TaskQueue: q, Input: input, OriginalExecutionRunId: exec.RunId, FirstExecutionRunId: exec.RunId, ParentWorkflowExecution: parent, ParentWorkflowNamespace: fixtureNamespace, WorkflowTaskTimeout: durationpb.New(10 * time.Second)}}
			var prev int64
			step := func(stage string) *ws.RespondWorkflowTaskCompletedRequest {
				schedule(hist)
				name := key + "-" + stage
				task := &ws.PollWorkflowTaskQueueResponse{TaskToken: []byte(name), WorkflowExecution: exec, WorkflowType: wt, History: hist, StartedEventId: int64(len(hist.Events)), PreviousStartedEventId: prev, Attempt: 1, WorkflowExecutionTaskQueue: q}
				prev = task.StartedEventId
				saveFixture(t, name+".task", task)
				service.tasks <- task
				select {
				case reply := <-service.done:
					require.Equal(t, task.TaskToken, reply.TaskToken)
					require.Len(t, reply.Commands, 1)
					saveFixture(t, name+".go", reply)
					completeTask(hist)
					return reply
				case msg := <-service.failed:
					t.Fatal(msg)
				case <-time.After(20 * time.Second):
					t.Fatal("no SDK completion " + name)
				}
				return nil
			}
			a := step("seed").Commands[0].GetScheduleActivityTaskCommandAttributes()
			require.NotNil(t, a)
			require.True(t, proto.Equal(a.Input, input))
			require.Equal(t, 7*24*time.Hour, a.StartToCloseTimeout.AsDuration())
			require.Equal(t, 30*time.Second, a.HeartbeatTimeout.AsDuration())
			require.Equal(t, 10*time.Second, a.RetryPolicy.InitialInterval.AsDuration())
			require.Equal(t, 5*time.Minute, a.RetryPolicy.MaximumInterval.AsDuration())
			s := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
			s.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input, StartToCloseTimeout: a.StartToCloseTimeout, HeartbeatTimeout: a.HeartbeatTimeout, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: s.EventId - 1}}
			b := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
			b.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: s.EventId, Attempt: 1}}
			if mode == "seed-failed" {
				problem := &failure.Failure{Message: "seed denied", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Fixture", NonRetryable: true}}}
				event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED).Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId, Identity: "mock", Failure: problem, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE}}
			} else {
				event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId}}
			}
			sig := step("signal").Commands[0].GetSignalExternalWorkflowExecutionCommandAttributes()
			require.NotNil(t, sig)
			require.Equal(t, parent.WorkflowId, sig.Execution.WorkflowId)
			require.Empty(t, sig.Execution.RunId)
			require.Equal(t, taskQueueUserDataReplicationDoneSignalType, sig.SignalName)
			var reason string
			require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(sig.Input, &reason))
			if mode == "seed-failed" {
				require.Contains(t, reason, "seed denied")
			} else {
				require.Empty(t, reason)
			}
			x := event(hist, enums.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED)
			x.Attributes = &h.HistoryEvent_SignalExternalWorkflowExecutionInitiatedEventAttributes{SignalExternalWorkflowExecutionInitiatedEventAttributes: &h.SignalExternalWorkflowExecutionInitiatedEventAttributes{WorkflowTaskCompletedEventId: x.EventId - 1, Namespace: sig.Namespace, WorkflowExecution: sig.Execution, SignalName: sig.SignalName, Input: sig.Input, Control: sig.Control}}
			if mode == "signal-failed" {
				event(hist, enums.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED).Attributes = &h.HistoryEvent_SignalExternalWorkflowExecutionFailedEventAttributes{SignalExternalWorkflowExecutionFailedEventAttributes: &h.SignalExternalWorkflowExecutionFailedEventAttributes{InitiatedEventId: x.EventId, Namespace: sig.Namespace, WorkflowExecution: sig.Execution, Cause: enums.SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND}}
			} else {
				event(hist, enums.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED).Attributes = &h.HistoryEvent_ExternalWorkflowExecutionSignaledEventAttributes{ExternalWorkflowExecutionSignaledEventAttributes: &h.ExternalWorkflowExecutionSignaledEventAttributes{InitiatedEventId: x.EventId, Namespace: sig.Namespace, WorkflowExecution: sig.Execution}}
			}
			end := step("end").Commands[0]
			if mode == "signal-failed" {
				f := end.GetFailWorkflowExecutionCommandAttributes()
				require.NotNil(t, f)
				event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED).Attributes = &h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &h.WorkflowExecutionFailedEventAttributes{WorkflowTaskCompletedEventId: prev + 1, Failure: f.Failure}}
			} else {
				require.NotNil(t, end.GetCompleteWorkflowExecutionCommandAttributes())
				event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED).Attributes = &h.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &h.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: prev + 1}}
			}
			saveFixture(t, key+".pb", hist)
			r := worker.NewWorkflowReplayer()
			if i == 0 {
				r.RegisterWorkflowWithOptions(ForceTaskQueueUserDataReplicationWorkflow, workflow.RegisterOptions{Name: typ})
			} else {
				r.RegisterWorkflowWithOptions(shardedTaskQueueUserDataReplicationWorkflow, workflow.RegisterOptions{Name: typ})
			}
			require.NoError(t, r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
			t.Logf("Go replay %s", key)
		}
	}
}
