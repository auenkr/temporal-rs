package migration

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	query "go.temporal.io/api/query/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/types/known/timestamppb"
	"sync"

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
func TestClassicOffline(t *testing.T)   { compareClassic(t, false) }
func TestClassicV2Offline(t *testing.T) { compareClassic(t, true) }
func compareClassic(t *testing.T, local bool) {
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

	typ := forceReplicationWorkflowName
	implementation := ForceReplicationWorkflow
	if local {
		typ = forceReplicationWorkflowV2Name
		implementation = ForceReplicationWorkflowV2
	}
	w.RegisterWorkflowWithOptions(implementation, workflow.RegisterOptions{Name: typ})
	w.RegisterWorkflowWithOptions(ForceTaskQueueUserDataReplicationWorkflow, workflow.RegisterOptions{Name: forceTaskQueueUserDataReplicationWorkflow})
	w.RegisterActivityWithOptions(func(_ context.Context, in MetadataRequest) (MetadataResponse, error) {
		if in.Namespace != "tenant" {
			return MetadataResponse{}, fmt.Errorf("unexpected namespace")
		}
		return MetadataResponse{NamespaceID: "ns-id", ShardCount: 4}, nil
	}, activity.RegisterOptions{Name: "GetMetadata"})

	var mu sync.Mutex
	var calls []string
	dc := converter.GetDefaultDataConverter()
	if local {
		record := func(ctx context.Context, kind string, request any) string {
			info := activity.GetInfo(ctx)
			if info.Attempt != 1 {
				panic("unexpected attempt")
			}
			mu.Lock()
			defer mu.Unlock()
			key := info.WorkflowExecution.ID
			args, err := dc.ToPayloads(request)
			if err != nil {
				panic(err)
			}
			saveFixture(t, fmt.Sprintf("%s-local-%s-%s.args", key, info.ActivityID, kind), args)
			calls = append(calls, kind)
			return key
		}
		w.RegisterActivityWithOptions(func(ctx context.Context, in *generateReplicationTasksRequest) error {
			if record(ctx, "generate", in) == "failed" {
				return temporal.NewNonRetryableApplicationError("denied", "Fixture", nil)
			}
			return nil
		}, activity.RegisterOptions{Name: "GenerateReplicationTasks"})
		w.RegisterActivityWithOptions(func(ctx context.Context, in *verifyReplicationTasksRequest) (verifyReplicationTasksResponse, error) {
			record(ctx, "verify", in)
			return verifyReplicationTasksResponse{VerifiedWorkflowCount: 1}, nil
		}, activity.RegisterOptions{Name: "VerifyReplicationTasks"})
	}
	require.NoError(t, w.Start())
	defer w.Stop()

	encode := func(v any) *common.Payloads { p, err := dc.ToPayloads(v); require.NoError(t, err); return p }
	for j, key := range []string{"namespace", "target", "fresh", "continue", "pages", "failed", "late"} {
		t.Log(key)
		mu.Lock()
		calls = nil
		mu.Unlock()
		notified := false
		hist := &h.History{}
		exec := &common.WorkflowExecution{WorkflowId: key, RunId: fmt.Sprintf("11111111-2222-4333-8444-%012d", j+1)}
		q := &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}
		wt := &common.WorkflowType{Name: typ}
		params := ForceReplicationParams{Namespace: "tenant", Query: "ExecutionStatus = 'Running'", TargetClusterName: "west", EnableVerification: true, TaskQueueUserDataReplicationParams: TaskQueueUserDataReplicationParams{PageSize: 9, RPS: 1.5}}
		first := exec.RunId
		switch key {
		case "namespace":
			params.Namespace = ""
		case "target":
			params.TargetClusterName = ""
		case "continue", "pages", "failed", "late":
			first = "88888888-2222-4333-8444-555555555555"
			params.ContinuedAsNewCount = 1
			params.TotalForceReplicateWorkflowCount = 20
			params.ReplicatedWorkflowCount = 7
			params.NextPageToken = []byte{9, 1}
			params.TaskQueueUserDataReplicationStatus.Done = key != "late"
			params.PageCountPerExecution = 1
			params.QPSQueue = QPSQueue{MaxSize: 3, Data: []QPSData{{Count: 7, Timestamp: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}}}
			if key == "pages" {
				params.PageCountPerExecution = 3
				params.ConcurrentActivityCount = 2
				params.OverallRps = 5
				params.GetParentInfoRPS = 7
			}
			if key == "failed" || key == "late" {
				params.EnableVerification = false
			}
		}
		event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED).Attributes = &h.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &h.WorkflowExecutionStartedEventAttributes{WorkflowType: wt, TaskQueue: q, Input: encode(params), OriginalExecutionRunId: exec.RunId, FirstExecutionRunId: first, WorkflowRunTimeout: durationpb.New(time.Hour), WorkflowTaskTimeout: durationpb.New(10 * time.Second)}}
		stage := 0
		var prev int64
		step := func() *ws.RespondWorkflowTaskCompletedRequest {
			schedule(hist)

			name := fmt.Sprintf("%s-%d", key, stage)
			stage++
			task := &ws.PollWorkflowTaskQueueResponse{TaskToken: []byte(name), WorkflowExecution: exec, WorkflowType: wt, History: hist, StartedEventId: int64(len(hist.Events)), PreviousStartedEventId: prev, Attempt: 1, WorkflowExecutionTaskQueue: q}
			if key == "continue" || key == "pages" {
				hist.Events[len(hist.Events)-1].EventTime = timestamppb.New(time.Date(2030, 1, 1, 0, 0, stage, 0, time.UTC))
			}
			if key == "pages" && stage == 2 {
				task.Queries = map[string]*query.WorkflowQuery{"status": {QueryType: forceReplicationStatusQueryType}}
			}
			prev = task.StartedEventId
			saveFixture(t, name+".task", task)
			service.tasks <- task
			select {
			case reply := <-service.done:
				require.Equal(t, task.TaskToken, reply.TaskToken)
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

		pages, generated, verified, children, started, finished := 0, 0, 0, 0, 0, 0
		done := false
		for !done && stage < 14 {
			reply := step()
			if local {
				mu.Lock()
				generated, verified = 0, 0
				for _, call := range calls {
					if call == "generate" {
						generated++
					} else {
						verified++
					}
				}
				mu.Unlock()
			}
			if key == "pages" && stage == 2 {
				var status ForceReplicationStatus
				require.NoError(t, dc.FromPayloads(reply.QueryResults["status"].Answer, &status))
				require.Equal(t, params.NextPageToken, status.PageTokenForRestart)
			}
			var complete []func()
			for _, c := range reply.Commands {
				switch c.CommandType {
				case enums.COMMAND_TYPE_RECORD_MARKER:
					m := c.GetRecordMarkerCommandAttributes()
					event(hist, enums.EVENT_TYPE_MARKER_RECORDED).Attributes = &h.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &h.MarkerRecordedEventAttributes{MarkerName: m.MarkerName, Details: m.Details, Failure: m.Failure, WorkflowTaskCompletedEventId: prev + 1}}
				case enums.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES:
					up := c.GetUpsertWorkflowSearchAttributesCommandAttributes()
					event(hist, enums.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES).Attributes = &h.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes: &h.UpsertWorkflowSearchAttributesEventAttributes{SearchAttributes: up.SearchAttributes, WorkflowTaskCompletedEventId: prev + 1}}
				case enums.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION:
					a := c.GetStartChildWorkflowExecutionCommandAttributes()
					children++
					require.Equal(t, "fresh", key)
					require.Equal(t, forceTaskQueueUserDataReplicationWorkflow, a.WorkflowType.Name)
					require.Equal(t, enums.PARENT_CLOSE_POLICY_ABANDON, a.ParentClosePolicy)
					require.Equal(t, key+"-task-queue-user-data-replicator", a.WorkflowId)
					child := event(hist, enums.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED)
					child.Attributes = &h.HistoryEvent_StartChildWorkflowExecutionInitiatedEventAttributes{StartChildWorkflowExecutionInitiatedEventAttributes: &h.StartChildWorkflowExecutionInitiatedEventAttributes{Namespace: a.Namespace, WorkflowId: a.WorkflowId, WorkflowType: a.WorkflowType, TaskQueue: a.TaskQueue, Input: a.Input, ParentClosePolicy: a.ParentClosePolicy, WorkflowTaskCompletedEventId: prev + 1}}
					ch := &common.WorkflowExecution{WorkflowId: a.WorkflowId, RunId: "22222222-2222-4333-8444-000000000001"}
					event(hist, enums.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED).Attributes = &h.HistoryEvent_ChildWorkflowExecutionStartedEventAttributes{ChildWorkflowExecutionStartedEventAttributes: &h.ChildWorkflowExecutionStartedEventAttributes{InitiatedEventId: child.EventId, Namespace: fixtureNamespace, WorkflowType: a.WorkflowType, WorkflowExecution: ch}}
				case enums.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK:
					a := c.GetScheduleActivityTaskCommandAttributes()
					s := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
					s.Attributes = &h.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &h.ActivityTaskScheduledEventAttributes{ActivityId: a.ActivityId, ActivityType: a.ActivityType, TaskQueue: a.TaskQueue, Input: a.Input, StartToCloseTimeout: a.StartToCloseTimeout, HeartbeatTimeout: a.HeartbeatTimeout, RetryPolicy: a.RetryPolicy, WorkflowTaskCompletedEventId: prev + 1}}
					var result *common.Payloads
					failed := false
					switch a.ActivityType.Name {
					case "EmitNamespaceMigrationWorkflowLifecycle":
						var in struct {
							Phase                 string
							VerifiedWorkflowCount *int64
							Status                string
						}
						require.NoError(t, dc.FromPayloads(a.Input, &in))
						if in.Phase == "namespace_force_replication_started" {
							started++
						} else {
							finished++
							if params.EnableVerification {
								require.NotNil(t, in.VerifiedWorkflowCount)
								require.Equal(t, params.ReplicatedWorkflowCount+int64(verified), *in.VerifiedWorkflowCount)
							} else {
								require.Nil(t, in.VerifiedWorkflowCount)
							}
							if key == "failed" || key == "late" {
								require.Equal(t, "failed", in.Status)
							} else {
								require.Equal(t, "succeeded", in.Status)
							}
						}
					case "CountWorkflow":
						result = encode(countWorkflowResponse{WorkflowCount: 20})
					case "ListWorkflows":
						var req ws.ListWorkflowExecutionsRequest
						require.NoError(t, dc.FromPayloads(a.Input, &req))
						if pages == 0 {
							require.Equal(t, params.NextPageToken, req.NextPageToken)
						} else {
							require.Equal(t, []byte{7, 2}, req.NextPageToken)
						}
						pages++
						out := listWorkflowsResponse{Executions: []*ExecutionInfo{{BusinessID: "alpha", RunID: fmt.Sprintf("run-%d", pages), ArchetypeID: 15}}}
						if pages == 1 && (key == "continue" || key == "pages") {
							out.NextPageToken = []byte{7, 2}
						}
						result = encode(out)
					case "GenerateReplicationTasks":
						require.False(t, local)
						generated++
						failed = key == "failed"
					case "VerifyReplicationTasks":
						require.False(t, local)
						verified++
						result = encode(verifyReplicationTasksResponse{VerifiedWorkflowCount: 1})
					default:
						t.Fatal(a.ActivityType.Name)
					}
					complete = append(complete, func() {
						b := event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_STARTED)
						b.Attributes = &h.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &h.ActivityTaskStartedEventAttributes{ScheduledEventId: s.EventId, Attempt: 1}}
						if failed {
							problem := &failure.Failure{Message: "denied", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Fixture", NonRetryable: true}}}
							event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_FAILED).Attributes = &h.HistoryEvent_ActivityTaskFailedEventAttributes{ActivityTaskFailedEventAttributes: &h.ActivityTaskFailedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId, Identity: "mock", Failure: problem, RetryState: enums.RETRY_STATE_NON_RETRYABLE_FAILURE}}
						} else {
							event(hist, enums.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).Attributes = &h.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &h.ActivityTaskCompletedEventAttributes{ScheduledEventId: s.EventId, StartedEventId: b.EventId, Result: result}}
						}
					})
				case enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION:
					require.Contains(t, []string{"fresh", "pages"}, key)
					event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED).Attributes = &h.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &h.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: prev + 1}}
					done = true
				case enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION:
					require.Contains(t, []string{"namespace", "target", "late", "failed"}, key)
					f := c.GetFailWorkflowExecutionCommandAttributes()
					event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED).Attributes = &h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &h.WorkflowExecutionFailedEventAttributes{WorkflowTaskCompletedEventId: prev + 1, Failure: f.Failure}}
					done = true
				case enums.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION:
					require.Equal(t, "continue", key)
					a := c.GetContinueAsNewWorkflowExecutionCommandAttributes()
					require.Equal(t, typ, a.WorkflowType.Name)
					var carried ForceReplicationParams
					require.NoError(t, dc.FromPayloads(a.Input, &carried))
					require.Equal(t, 2, carried.ContinuedAsNewCount)
					require.Equal(t, int64(8), carried.ReplicatedWorkflowCount)
					require.Equal(t, []byte{7, 2}, carried.NextPageToken)
					event(hist, enums.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW).Attributes = &h.HistoryEvent_WorkflowExecutionContinuedAsNewEventAttributes{WorkflowExecutionContinuedAsNewEventAttributes: &h.WorkflowExecutionContinuedAsNewEventAttributes{WorkflowTaskCompletedEventId: prev + 1, WorkflowType: a.WorkflowType, Input: a.Input, TaskQueue: q, NewExecutionRunId: "33333333-2222-4333-8444-555555555555"}}
					done = true
				default:
					t.Fatal(c)
				}
			}
			for _, finish := range complete {
				finish()
			}
			if local && !notified && ((key == "late" && generated == 1) || (key == "fresh" && verified == 1)) {
				require.False(t, done)
				require.Zero(t, finished)
				notified = true
				reason := ""
				if key == "late" {
					reason = "seed denied"
				}
				signal(taskQueueUserDataReplicationDoneSignalType, reason)
			} else if len(reply.Commands) == 0 {
				require.False(t, local)
				switch key {
				case "fresh":
					signal(taskQueueUserDataReplicationDoneSignalType, "")
				case "late":
					signal(taskQueueUserDataReplicationDoneSignalType, "seed denied")
				default:
					t.Fatal("unexpected empty task")
				}
			}
		}
		require.True(t, done)
		if j >= 2 {
			want := 1
			if key == "pages" {
				want = 2
			}
			require.Equal(t, want, pages)
			require.Equal(t, want, generated)
			if local {
				mu.Lock()
				observed := append([]string(nil), calls...)
				mu.Unlock()
				t.Logf("local %s: %v", key, observed)
				require.Equal(t, "generate", observed[0])
			}
			if params.EnableVerification {
				require.Equal(t, want, verified)
			} else {
				require.Zero(t, verified)
			}
			if key == "fresh" {
				require.Equal(t, 1, children)
				require.Equal(t, 1, started)
			} else {
				require.Zero(t, children)
				require.Zero(t, started)
			}
			if key == "continue" {
				require.Zero(t, finished)
			} else {
				require.Equal(t, 1, finished)
			}
		}
		saveFixture(t, key+".pb", hist)
		r := worker.NewWorkflowReplayer()
		r.RegisterWorkflowWithOptions(implementation, workflow.RegisterOptions{Name: typ})
		r.RegisterWorkflowWithOptions(ForceTaskQueueUserDataReplicationWorkflow, workflow.RegisterOptions{Name: forceTaskQueueUserDataReplicationWorkflow})
		// Child IDs derive from the real parent ID, not the replayer's default.
		options := worker.ReplayWorkflowHistoryOptions{
			OriginalExecution: workflow.Execution{ID: exec.WorkflowId, RunID: exec.RunId},
		}
		require.NoError(t, r.ReplayWorkflowHistoryWithOptions(log.NewSdkLogger(log.NewNoopLogger()), hist, options))
		t.Logf("Go replay %s tasks=%d", key, stage)
	}
}
