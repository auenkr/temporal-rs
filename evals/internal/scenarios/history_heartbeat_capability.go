package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	enumspb "go.temporal.io/api/enums/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/protobuf/proto"
)

var HistoryHeartbeatCapability = Scenario{Name: "history_heartbeat_capability", Once: true, Run: historyHeartbeatCapability}

func historyHeartbeatCapability(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	api := env.Client.WorkflowService()
	desc, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := hs.NewHistoryServiceClient(conn)
	supported := &ws.PollWorkflowTaskQueueRequest_Capabilities{SupportsWorkflowHeartbeatNotification: true}
	control := "temporal-sys/worker-commands/" + env.Namespace + "/" + uuid.NewString()
	for _, test := range []struct {
		name, queue, want string
		caps              *ws.PollWorkflowTaskQueueRequest_Capabilities
	}{
		{"absent", control, "", nil},
		{"false", control, "", &ws.PollWorkflowTaskQueueRequest_Capabilities{}},
		{"true", control, control, supported},
		{"empty", "", "", supported},
	} {
		id := uuid.NewString()
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowTaskTimeout: time.Minute}, waitWorkflow)
		if err != nil {
			return err
		}
		poll := &ws.PollWorkflowTaskQueueRequest{
			Namespace: env.Namespace, Identity: "capability-probe", Capabilities: test.caps, WorkerControlTaskQueue: test.queue,
			TaskQueue: &queuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		}
		first, err := api.PollWorkflowTaskQueue(ctx, poll)
		if err != nil || first.GetStartedEventId() != 3 || first.GetWorkflowExecution().GetRunId() != run.GetRunID() || len(first.GetTaskToken()) == 0 {
			return fmt.Errorf("%s ordinary start: %v", test.name, err)
		}
		check := func(started int64) (repairRow, error) {
			row, err := readRepair(ctx, ns, run)
			if err != nil {
				return row, err
			}
			info := row.info
			if row.next != started+1 || info.WorkflowTaskScheduledEventId != started-1 || info.WorkflowTaskStartedEventId != started || info.WorkflowTaskWorkerControlQueue != test.want {
				return row, fmt.Errorf("%s next=%d scheduled=%d started=%d queue=%q want=%q", test.name, row.next, info.WorkflowTaskScheduledEventId, info.WorkflowTaskStartedEventId, info.WorkflowTaskWorkerControlQueue, test.want)
			}
			fmt.Printf("capability=%s started=%d version=%d queue=%q\n", test.name, started, row.version, test.want)
			return row, nil
		}
		before, err := check(3)
		if err != nil {
			return err
		}
		poll.WorkerControlTaskQueue = control + "-replay"
		poll.Capabilities = supported
		replay, err := history.RecordWorkflowTaskStarted(ctx, &hs.RecordWorkflowTaskStartedRequest{
			NamespaceId: ns, WorkflowExecution: first.WorkflowExecution, ScheduledEventId: 2,
			RequestId: before.info.WorkflowTaskRequestId, PollRequest: poll,
		})
		if err != nil || replay.GetStartedEventId() != 3 || replay.GetScheduledEventId() != 2 || replay.GetAttempt() != first.Attempt {
			return fmt.Errorf("%s start replay: %v", test.name, err)
		}
		after, err := check(3)
		if err != nil || after.version != before.version || !proto.Equal(after.info, before.info) {
			return fmt.Errorf("%s replay changed persisted start: %v", test.name, err)
		}
		response, err := api.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, TaskToken: first.TaskToken, Identity: poll.Identity,
			ReturnNewWorkflowTask: true, ForceCreateNewWorkflowTask: true, WorkerControlTaskQueue: control + "-completion",
		})
		inline := response.GetWorkflowTask()
		if err != nil || inline.GetStartedEventId() != 6 || inline.GetWorkflowExecution().GetRunId() != run.GetRunID() || len(inline.GetTaskToken()) == 0 {
			return fmt.Errorf("%s inline start=%d: %v", test.name, inline.GetStartedEventId(), err)
		}
		if _, err := check(6); err != nil {
			return err
		}
		_, err = api.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, Identity: poll.Identity, TaskToken: inline.TaskToken,
			Commands: []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}},
			}},
		})
		if err != nil {
			return err
		}
		events, err := (resetWorkflow{env: env, id: id}).history(ctx, run.GetRunID())
		if err != nil || len(events) != 8 || events[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 || events[5].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 5 || events[6].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 6 || events[7].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 7 {
			return fmt.Errorf("%s expected linked inline completion, events=%d: %v", test.name, len(events), err)
		}
	}
	return nil
}
