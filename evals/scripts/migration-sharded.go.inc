package migration

import (
	"fmt"
	"github.com/stretchr/testify/require"
	cmd "go.temporal.io/api/command/v1"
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

// Reuse the loopback service and event builders from the user data overlay.
func TestShardedOffline(t *testing.T) {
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

	typ := shardedForceReplicationWorkerName
	w.RegisterWorkflowWithOptions(shardedForceReplicationWorker, workflow.RegisterOptions{Name: typ})
	require.NoError(t, w.Start())
	defer w.Stop()
	dc := converter.GetDefaultDataConverter()
	encode := func(v any) *common.Payloads { p, err := dc.ToPayloads(v); require.NoError(t, err); return p }
	for j, key := range []string{"empty", "list-failed", "batch-failed", "pages", "checkpoint", "release", "progress", "parallel"} {
		t.Log(key)
		hist := &h.History{}
		parent := &common.WorkflowExecution{WorkflowId: "replication-parent", RunId: "99999999-2222-4333-8444-555555555555"}
		exec := &common.WorkflowExecution{WorkflowId: key, RunId: fmt.Sprintf("11111111-2222-4333-8444-%012d", j+1)}
		q := &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}
		wt := &common.WorkflowType{Name: typ}
		params := shardedChildParams{Namespace: "tenant", NamespaceID: "namespace-id", TargetClusterName: "west", Query: "ExecutionStatus = 'Running'", TargetShardCount: 1, BatchSize: 2, MaxExecsPerShard: 2, ListWorkflowsPageSize: 10, ConcurrentBatchCount: 1, ShardNoProgress: time.Minute, IdleShardCost: time.Second, PerBatchGenerateRPS: 1.5, StartPageToken: []byte{0, 255, 1}}
		if key == "release" || key == "parallel" {
			params.ConcurrentBatchCount = 2
			params.MaxExecsPerShard = 1
		}
		if key == "parallel" {
			params.TargetShardCount = 512
			params.BatchSize = 1
		}
		input := encode(params)
		event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED).Attributes = &h.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &h.WorkflowExecutionStartedEventAttributes{WorkflowType: wt, TaskQueue: q, Input: input, OriginalExecutionRunId: exec.RunId, FirstExecutionRunId: exec.RunId, ParentWorkflowExecution: parent, ParentWorkflowNamespace: fixtureNamespace, WorkflowTaskTimeout: durationpb.New(10 * time.Second)}}

		stage := 0
		var prev int64
		step := func(count int) *ws.RespondWorkflowTaskCompletedRequest {
			schedule(hist)
			if key == "checkpoint" && stage == 1 {
				hist.Events[len(hist.Events)-1].GetWorkflowTaskStartedEventAttributes().SuggestContinueAsNew = true
			}
			name := fmt.Sprintf("%s-%d", key, stage)
			stage++
			task := &ws.PollWorkflowTaskQueueResponse{TaskToken: []byte(name), WorkflowExecution: exec, WorkflowType: wt, History: hist, StartedEventId: int64(len(hist.Events)), PreviousStartedEventId: prev, Attempt: 1, WorkflowExecutionTaskQueue: q}
			prev = task.StartedEventId
			saveFixture(t, name+".task", task)
			service.tasks <- task
			select {
			case reply := <-service.done:
				require.Equal(t, task.TaskToken, reply.TaskToken)
				require.Len(t, reply.Commands, count)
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

		type pending struct {
			id int64
			a  *cmd.ScheduleActivityTaskCommandAttributes
		}
		scheduleActivity := func(c *cmd.Command, name string) pending {
			a := c.GetScheduleActivityTaskCommandAttributes()
			require.NotNil(t, a)
			require.Equal(t, name, a.ActivityType.Name)
			s := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
			s.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input, StartToCloseTimeout: a.StartToCloseTimeout, HeartbeatTimeout: a.HeartbeatTimeout, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: prev + 1}}
			return pending{s.EventId, a}
		}
		complete := func(p pending, result any) {
			b := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
			b.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: p.id, Attempt: 1}}
			if result == nil {
				problem := &failure.Failure{Message: "mock failure", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Fixture", NonRetryable: true}}}
				event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED).Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: p.id, StartedEventId: b.EventId, Identity: "mock", Failure: problem, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE}}
			} else {
				event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: p.id, StartedEventId: b.EventId, Result: encode(result)}}
			}
		}
		timer := func(c *cmd.Command) int64 {
			a := c.GetStartTimerCommandAttributes()
			require.NotNil(t, a)
			require.Equal(t, time.Minute, a.StartToFireTimeout.AsDuration())
			e := event(hist, enums.EVENT_TYPE_TIMER_STARTED)
			e.Attributes = &h.HistoryEvent_TimerStartedEventAttributes{TimerStartedEventAttributes: &h.TimerStartedEventAttributes{TimerId: a.TimerId, StartToFireTimeout: a.StartToFireTimeout, WorkflowTaskCompletedEventId: prev + 1}}
			return e.EventId
		}
		first := step(2).Commands
		listing := scheduleActivity(first[0], shardedListWorkflowsActivityName)
		timerID := timer(first[1])
		batch := func(c *cmd.Command) pending { return scheduleActivity(c, shardedReplicateBatchActivityName) }
		one := replicateBatchResult{VerifiedCount: 1}
		runs := []*ExecutionInfo{{BusinessID: "z", RunID: "older"}, {BusinessID: "alpha", RunID: "first", ArchetypeID: 17}, {BusinessID: "alpha", RunID: "second"}}
		next := []byte{9, 0, 1}
		var expected shardedChildResult
		switch key {
		case "empty":
			complete(listing, listWorkflowsResponse{})
		case "list-failed":
			complete(listing, nil)
		case "batch-failed":
			complete(listing, listWorkflowsResponse{Executions: runs[:1]})
			complete(batch(step(1).Commands[0]), nil)
		case "pages", "checkpoint":
			complete(listing, listWorkflowsResponse{Executions: runs, NextPageToken: next})
			complete(batch(step(1).Commands[0]), replicateBatchResult{VerifiedCount: 2})
			if key == "pages" {
				more := scheduleActivity(step(1).Commands[0], shardedListWorkflowsActivityName)
				complete(more, listWorkflowsResponse{})
			} else {
				expected.NextPageToken = next
			}
			complete(batch(step(1).Commands[0]), one)
			expected.VerifiedCount = 3
		case "release":
			complete(listing, listWorkflowsResponse{Executions: runs})
			old := batch(step(1).Commands[0])
			release := func() {
				event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED).Attributes = &h.HistoryEvent_WorkflowExecutionSignaledEventAttributes{WorkflowExecutionSignaledEventAttributes: &h.WorkflowExecutionSignaledEventAttributes{SignalName: releaseShardsSignalName, Input: encode(releaseShardsPayload{BatchID: 1, Shards: []int32{1}})}}
			}
			release()
			newer := batch(step(1).Commands[0])
			release()
			complete(old, one)
			step(0)
			complete(newer, one)
			complete(batch(step(1).Commands[0]), one)
			expected.VerifiedCount = 3
		case "parallel":
			complete(listing, listWorkflowsResponse{Executions: runs[:2]})
			pair := step(2).Commands
			left, right := batch(pair[0]), batch(pair[1])
			complete(right, one)
			complete(left, one)
			expected.VerifiedCount = 2
		case "progress":
			complete(listing, listWorkflowsResponse{Executions: runs})
			complete(batch(step(1).Commands[0]), replicateBatchResult{VerifiedCount: 2})
			held := batch(step(1).Commands[0])
			event(hist, enums.EVENT_TYPE_TIMER_FIRED).Attributes = &h.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &h.TimerFiredEventAttributes{StartedEventId: timerID, TimerId: first[1].GetStartTimerCommandAttributes().TimerId}}
			sig := step(1).Commands[0].GetSignalExternalWorkflowExecutionCommandAttributes()
			require.NotNil(t, sig)
			require.Equal(t, shardedProgressSignalName, sig.SignalName)
			require.Equal(t, parent.RunId, sig.Execution.RunId)
			var report shardedProgressPayload
			require.NoError(t, dc.FromPayloads(sig.Input, &report))
			require.Equal(t, shardedProgressPayload{ChildRunID: exec.RunId, VerifiedCount: 2}, report)
			x := event(hist, enums.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED)
			x.Attributes = &h.HistoryEvent_SignalExternalWorkflowExecutionInitiatedEventAttributes{SignalExternalWorkflowExecutionInitiatedEventAttributes: &h.SignalExternalWorkflowExecutionInitiatedEventAttributes{WorkflowTaskCompletedEventId: x.EventId - 1, Namespace: sig.Namespace, WorkflowExecution: sig.Execution, SignalName: sig.SignalName, Input: sig.Input, Control: sig.Control}}
			event(hist, enums.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED).Attributes = &h.HistoryEvent_ExternalWorkflowExecutionSignaledEventAttributes{ExternalWorkflowExecutionSignaledEventAttributes: &h.ExternalWorkflowExecutionSignaledEventAttributes{InitiatedEventId: x.EventId, Namespace: sig.Namespace, WorkflowExecution: sig.Execution}}
			timer(step(1).Commands[0])
			complete(held, one)
			expected.VerifiedCount = 3
		}
		end := step(1).Commands[0]
		if key == "list-failed" || key == "batch-failed" {
			f := end.GetFailWorkflowExecutionCommandAttributes()
			require.NotNil(t, f)
			require.Equal(t, "mock failure", f.Failure.GetCause().GetMessage())
			event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED).Attributes = &h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &h.WorkflowExecutionFailedEventAttributes{WorkflowTaskCompletedEventId: prev + 1, Failure: f.Failure}}
		} else {
			out := end.GetCompleteWorkflowExecutionCommandAttributes()
			require.NotNil(t, out)
			var result shardedChildResult
			require.NoError(t, dc.FromPayloads(out.Result, &result))
			require.Equal(t, expected, result)
			event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED).Attributes = &h.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &h.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: prev + 1, Result: out.Result}}
		}
		saveFixture(t, key+".pb", hist)
		r := worker.NewWorkflowReplayer()
		r.RegisterWorkflowWithOptions(shardedForceReplicationWorker, workflow.RegisterOptions{Name: typ})
		require.NoError(t, r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
		t.Logf("Go replay %s tasks=%d", key, stage)
	}
}
