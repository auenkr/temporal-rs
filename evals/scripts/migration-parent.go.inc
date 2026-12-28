package migration

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	query "go.temporal.io/api/query/v1"
	"go.temporal.io/sdk/activity"
	"google.golang.org/protobuf/types/known/timestamppb"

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

// Reuse the loopback service and event builders from the user data overlay.
func TestShardedParentOffline(t *testing.T) {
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

	typ := shardedForceReplicationWorkflowName
	w.RegisterWorkflowWithOptions(ShardedForceReplicationWorkflow, workflow.RegisterOptions{Name: typ})
	w.RegisterWorkflowWithOptions(shardedForceReplicationWorker, workflow.RegisterOptions{Name: shardedForceReplicationWorkerName})
	w.RegisterWorkflowWithOptions(shardedTaskQueueUserDataReplicationWorkflow, workflow.RegisterOptions{Name: shardedTaskQueueUserDataReplicationWorkflowName})
	w.RegisterActivityWithOptions(func(_ context.Context, in MetadataRequest) (MetadataResponse, error) {
		if in.Namespace != "tenant" {
			return MetadataResponse{}, fmt.Errorf("unexpected namespace")
		}
		return MetadataResponse{NamespaceID: "ns-id", ShardCount: 4}, nil
	}, activity.RegisterOptions{Name: shardedGetMetadataActivityName})
	w.RegisterActivityWithOptions(func(_ context.Context, in DescribeTargetClusterRequest) (DescribeTargetClusterResponse, error) {
		if in.TargetClusterName != "west" {
			return DescribeTargetClusterResponse{}, fmt.Errorf("unexpected target")
		}
		return DescribeTargetClusterResponse{ShardCount: 32}, nil
	}, activity.RegisterOptions{Name: shardedDescribeTargetClusterActivityName})
	require.NoError(t, w.Start())
	defer w.Stop()
	dc := converter.GetDefaultDataConverter()
	encode := func(v any) *common.Payloads { p, err := dc.ToPayloads(v); require.NoError(t, err); return p }
	for j, key := range []string{"namespace", "target", "minimum", "maximum", "fresh", "ranges", "continue", "late", "rejected"} {
		t.Log(key)
		hist := &h.History{}
		exec := &common.WorkflowExecution{WorkflowId: key, RunId: fmt.Sprintf("11111111-2222-4333-8444-%012d", j+1)}
		q := &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}
		wt := &common.WorkflowType{Name: typ}
		params := ShardedForceReplicationParams{Namespace: "tenant", TargetClusterName: "west", Query: "ExecutionStatus = 'Running'", TaskQueueUserDataReplicationParams: TaskQueueUserDataReplicationParams{PageSize: 9, RPS: 1.5}}
		switch key {
		case "namespace":
			params.Namespace = ""
		case "target":
			params.TargetClusterName = ""
		case "minimum":
			params.MaxExecsPerShard = 4
		case "maximum":
			params.BatchSize = 12
		case "ranges", "continue", "late", "rejected":
			params.ContinuedAsNewCount = 1
			params.TotalForceReplicateWorkflowCount = 20
			params.ReplicatedWorkflowCount = 7
			params.NextPageToken = []byte{9, 1}
			params.BatchSize = 12
			params.MaxExecsPerShard = 5
			params.ConcurrentBatchCount = 3
			params.TaskQueueUserDataReplicationStatus.Done = key != "late"
			params.QPSQueue = QPSQueue{MaxSize: 4, Data: []QPSData{{Count: 7, Timestamp: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}}}
		}
		event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED).Attributes = &h.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &h.WorkflowExecutionStartedEventAttributes{WorkflowType: wt, TaskQueue: q, Input: encode(params), OriginalExecutionRunId: exec.RunId, FirstExecutionRunId: exec.RunId, WorkflowRunTimeout: durationpb.New(time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second)}}
		stage := 0
		var prev int64
		step := func(count int) *ws.RespondWorkflowTaskCompletedRequest {
			schedule(hist)
			if key == "continue" && stage == 1 {
				hist.Events[len(hist.Events)-1].GetWorkflowTaskStartedEventAttributes().SuggestContinueAsNew = true
			}
			name := fmt.Sprintf("%s-%d", key, stage)
			stage++
			task := &ws.PollWorkflowTaskQueueResponse{TaskToken: []byte(name), WorkflowExecution: exec, WorkflowType: wt, History: hist, StartedEventId: int64(len(hist.Events)), PreviousStartedEventId: prev, Attempt: 1, WorkflowExecutionTaskQueue: q}
			if key == "continue" {
				hist.Events[len(hist.Events)-1].EventTime = timestamppb.New(time.Date(2030, 1, 1, 0, 0, stage, 0, time.UTC))
			}
			if key == "ranges" && stage == 2 {
				task.Queries = map[string]*query.WorkflowQuery{"status": {QueryType: forceReplicationStatusQueryType}}
			}
			prev = task.StartedEventId
			saveFixture(t, name+".task", task)
			service.tasks <- task
			select {
			case reply := <-service.done:
				require.Equal(t, task.TaskToken, reply.TaskToken)
				require.Len(t, reply.Commands, count, "%s %v", name, reply.Commands)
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

		signal := func(name string, payload any) {
			event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED).Attributes = &h.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: &h.WorkflowExecutionSignaledEventAttributes{SignalName: name, Input: encode(payload)}}
		}
		start := func(c *cmd.Command, data bool, index int) func([]byte) {
			a := c.GetStartChildWorkflowExecutionCommandAttributes()
			require.NotNil(t, a)
			if data {
				require.Equal(t, shardedTaskQueueUserDataReplicationWorkflowName, a.WorkflowType.Name)
				require.Equal(t, enums.PARENT_CLOSE_POLICY_ABANDON, a.ParentClosePolicy)
				require.Equal(t, key+"-task-queue-user-data-replicator", a.WorkflowId)
			} else {
				require.Equal(t, shardedForceReplicationWorkerName, a.WorkflowType.Name)
				require.Equal(t, enums.PARENT_CLOSE_POLICY_TERMINATE, a.ParentClosePolicy)
				var args shardedChildParams
				require.NoError(t, dc.FromPayloads(a.Input, &args))
				require.Equal(t, "ns-id", args.NamespaceID)
				require.Equal(t, int32(32), args.TargetShardCount)
				if index == 2 {
					require.Equal(t, []byte{7, 2}, args.StartPageToken)
				} else {
					require.Equal(t, params.NextPageToken, args.StartPageToken)
				}
			}
			child := event(hist, enums.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED)
			child.Attributes = &h.HistoryEvent_StartChildWorkflowExecutionInitiatedEventAttributes{StartChildWorkflowExecutionInitiatedEventAttributes: &h.StartChildWorkflowExecutionInitiatedEventAttributes{
				Namespace: a.Namespace, WorkflowId: a.WorkflowId, WorkflowType: a.WorkflowType, TaskQueue: a.TaskQueue, Input: a.Input, ParentClosePolicy: a.ParentClosePolicy, WorkflowIdReusePolicy: a.WorkflowIdReusePolicy, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: prev + 1, WorkflowExecutionTimeout: a.WorkflowExecutionTimeout, WorkflowRunTimeout: a.WorkflowRunTimeout, WorkflowTaskTimeout: a.WorkflowTaskTimeout}}
			if key == "rejected" {
				event(hist, enums.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED).Attributes = &h.HistoryEvent_StartChildWorkflowExecutionFailedEventAttributes{StartChildWorkflowExecutionFailedEventAttributes: &h.StartChildWorkflowExecutionFailedEventAttributes{InitiatedEventId: child.EventId, WorkflowTaskCompletedEventId: prev + 1, Namespace: fixtureNamespace, WorkflowId: a.WorkflowId, WorkflowType: a.WorkflowType, Cause: enums.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS}}
				return nil
			}
			ch := &common.WorkflowExecution{WorkflowId: a.WorkflowId, RunId: fmt.Sprintf("22222222-2222-4333-8444-%012d", index)}
			started := event(hist, enums.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED)
			started.Attributes = &h.HistoryEvent_ChildWorkflowExecutionStartedEventAttributes{ChildWorkflowExecutionStartedEventAttributes: &h.ChildWorkflowExecutionStartedEventAttributes{InitiatedEventId: child.EventId, Namespace: fixtureNamespace, WorkflowType: a.WorkflowType, WorkflowExecution: ch}}
			return func(token []byte) {
				event(hist, enums.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED).Attributes = &h.HistoryEvent_ChildWorkflowExecutionCompletedEventAttributes{ChildWorkflowExecutionCompletedEventAttributes: &h.ChildWorkflowExecutionCompletedEventAttributes{InitiatedEventId: child.EventId, StartedEventId: started.EventId, Namespace: fixtureNamespace, WorkflowType: a.WorkflowType, WorkflowExecution: ch, Result: encode(shardedChildResult{VerifiedCount: 4, NextPageToken: token})}}
			}
		}
		var end *cmd.Command
		if j < 3 {
			end = step(1).Commands[0]
		} else {
			first := step(3).Commands
			for _, c := range first[:2] {
				m := c.GetRecordMarkerCommandAttributes()
				require.NotNil(t, m)
				event(hist, enums.EVENT_TYPE_MARKER_RECORDED).Attributes = &h.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &h.MarkerRecordedEventAttributes{MarkerName: m.MarkerName, Details: m.Details, Failure: m.Failure, WorkflowTaskCompletedEventId: prev + 1}}
			}
			next := first[2]
			if key == "maximum" {
				end = next
			} else {
				if key == "fresh" {
					a := next.GetScheduleActivityTaskCommandAttributes()
					require.NotNil(t, a)
					require.Equal(t, shardedCountWorkflowActivityName, a.ActivityType.Name)
					s := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
					s.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input, StartToCloseTimeout: a.StartToCloseTimeout, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: prev + 1}}
					b := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
					b.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: s.EventId, Attempt: 1}}
					event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId, Result: encode(countWorkflowResponse{WorkflowCount: 20})}}
					start(step(1).Commands[0], true, 0)
					next = step(1).Commands[0]
				}
				finish := start(next, false, 1)
				switch key {
				case "fresh":
					finish(nil)
					step(0)
					signal(taskQueueUserDataReplicationDoneSignalType, "")
				case "late":
					finish(nil)
					step(0)
					signal(taskQueueUserDataReplicationDoneSignalType, "seed denied")
				case "continue":
					finish([]byte{7, 2})
				case "ranges":
					for _, report := range []shardedProgressPayload{{"old", 99}, {"22222222-2222-4333-8444-000000000001", 3}, {"22222222-2222-4333-8444-000000000001", 1}} {
						signal(shardedProgressSignalName, report)
					}
					answer := step(0).QueryResults["status"]
					require.NotNil(t, answer)
					var status ForceReplicationStatus
					require.NoError(t, dc.FromPayloads(answer.Answer, &status))
					require.Equal(t, int64(10), status.ReplicatedWorkflowCount)
					require.Equal(t, params.NextPageToken, status.PageTokenForRestart)
					finish([]byte{7, 2})
					start(step(1).Commands[0], false, 2)(nil)
				}
				end = step(1).Commands[0]
			}
		}
		switch key {
		case "fresh", "ranges":
			require.NotNil(t, end.GetCompleteWorkflowExecutionCommandAttributes())
			event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED).Attributes = &h.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &h.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: prev + 1}}
		case "continue":
			a := end.GetContinueAsNewWorkflowExecutionCommandAttributes()
			require.NotNil(t, a)
			var carried ShardedForceReplicationParams
			require.NoError(t, dc.FromPayloads(a.Input, &carried))
			require.Equal(t, 2, carried.ContinuedAsNewCount)
			require.Equal(t, int64(11), carried.ReplicatedWorkflowCount)
			require.Equal(t, []byte{7, 2}, carried.NextPageToken)
			event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW).Attributes = &h.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes{WorkflowExecutionContinuedAsNewEventAttributes: &h.WorkflowExecutionContinuedAsNewEventAttributes{WorkflowTaskCompletedEventId: prev + 1, WorkflowType: a.WorkflowType, Input: a.Input, TaskQueue: q, NewExecutionRunId: "33333333-2222-4333-8444-555555555555"}}
		default:
			f := end.GetFailWorkflowExecutionCommandAttributes()
			require.NotNil(t, f)
			event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED).Attributes = &h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &h.WorkflowExecutionFailedEventAttributes{WorkflowTaskCompletedEventId: prev + 1, Failure: f.Failure}}
		}
		saveFixture(t, key+".pb", hist)
		r := worker.NewWorkflowReplayer()
		r.RegisterWorkflowWithOptions(ShardedForceReplicationWorkflow, workflow.RegisterOptions{Name: typ})
		r.RegisterWorkflowWithOptions(shardedForceReplicationWorker, workflow.RegisterOptions{Name: shardedForceReplicationWorkerName})
		r.RegisterWorkflowWithOptions(shardedTaskQueueUserDataReplicationWorkflow, workflow.RegisterOptions{Name: shardedTaskQueueUserDataReplicationWorkflowName})
		// Child IDs derive from the real parent ID, not the replayer's default.
		options := worker.ReplayWorkflowHistoryOptions{
			OriginalExecution: workflow.Execution{ID: exec.WorkflowId, RunID: exec.RunId},
		}
		require.NoError(t, r.ReplayWorkflowHistoryWithOptions(log.NewSdkLogger(log.NewNoopLogger()), hist, options))
		t.Logf("Go replay %s tasks=%d", key, stage)
	}
}
