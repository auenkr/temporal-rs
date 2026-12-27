package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const historyStickyLossName = "history_sticky_loss"

var HistoryStickyReset = Scenario{Name: "history_sticky_reset", Once: true, Run: historyStickyReset}
var HistoryStickyLoss = Scenario{Name: historyStickyLossName, Once: true, Run: historyStickyReset}

func historyStickyReset(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	description, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	for _, target := range []string{cluster.Go, os.Getenv("HISTORY_IMPL")} {
		if err := stickyTakeover(ctx, env, description.GetNamespaceInfo().GetId(), target); err != nil {
			return fmt.Errorf("sticky takeover to %s: %w", target, err)
		}
	}
	return nil
}

func stickyTakeover(ctx context.Context, env *Env, ns, target string) error {
	service := env.Client.WorkflowService()
	id := "sticky-" + uuid.NewString()
	normal := &tq.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	sticky := &tq.TaskQueue{Name: id + "-worker", NormalName: id, Kind: enumspb.TASK_QUEUE_KIND_STICKY}
	timeout := durationpb.New(30 * time.Second)
	started, err := service.StartWorkflowExecution(ctx, &ws.StartWorkflowExecutionRequest{
		Namespace: env.Namespace, WorkflowId: id, WorkflowType: &commonpb.WorkflowType{Name: "stickyProbe"},
		TaskQueue: normal, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(3 * time.Minute),
	})
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: started.RunId}
	row := func() (string, error) {
		return chainSQL(ctx, id, `SELECT db_record_version,next_event_id,encode(data,'hex') FROM executions WHERE workflow_id=:'wid';`)
	}
	poll := func(queue *tq.TaskQueue, signal string) (*ws.PollWorkflowTaskQueueResponse, error) {
		limited, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		type result struct {
			task *ws.PollWorkflowTaskQueueResponse
			err  error
		}
		pending := make(chan result, 1)
		go func() {
			task, err := service.PollWorkflowTaskQueue(limited, &ws.PollWorkflowTaskQueueRequest{Namespace: env.Namespace, Identity: "sticky-probe", TaskQueue: queue})
			pending <- result{task, err}
		}()
		if signal != "" {
			select {
			case early := <-pending:
				return nil, fmt.Errorf("task before signal: %v %v", early.task, early.err)
			case <-time.After(400 * time.Millisecond):
			}
			if err := env.Client.SignalWorkflow(limited, id, started.RunId, signal, nil); err != nil {
				return nil, err
			}
		}
		response := <-pending
		task := response.task
		events := task.GetHistory().GetEvents()
		if response.err != nil || !proto.Equal(task.GetWorkflowExecution(), execution) || len(task.GetTaskToken()) == 0 || len(events) == 0 || task.Attempt != 1 {
			return nil, fmt.Errorf("poll %s: %v %v", queue.Name, task, response.err)
		}
		first := int64(1)
		if queue == sticky {
			first = task.PreviousStartedEventId + 1
			if first <= 1 {
				return nil, fmt.Errorf("no sticky replay boundary")
			}
		}
		if events[0].EventId != first || events[len(events)-1].EventId != task.StartedEventId {
			return nil, fmt.Errorf("wrong replay on %s: expected first=%d last=%d", queue.Name, first, task.StartedEventId)
		}
		if signal != "" {
			found := false
			for _, event := range events {
				if event.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == signal {
					found = true
				}
			}
			if !found {
				return nil, fmt.Errorf("missing signal %s", signal)
			}
		}
		fmt.Printf("queue=%s signal=%s replay=%d..%d\n", queue.Name, signal, first, task.StartedEventId)
		return task, nil
	}
	bind := func(task *ws.PollWorkflowTaskQueueResponse) error {
		_, err := service.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, Identity: "sticky-probe", TaskToken: task.TaskToken,
			StickyAttributes: &tq.StickyExecutionAttributes{WorkerTaskQueue: sticky, ScheduleToStartTimeout: timeout},
		})
		return err
	}
	task, err := poll(normal, "")
	if err != nil {
		return err
	}
	if err := bind(task); err != nil {
		return err
	}
	if os.Getenv("EVALS_SCENARIO") == historyStickyLossName {
		return stickyLoss(ctx, env, ns, execution, target, normal, sticky, poll, bind)
	}
	reset := func() (string, error) {
		conn, err := historyConn(ctx)
		if err != nil {
			return "", err
		}
		defer conn.Close()
		history := historyservice.NewHistoryServiceClient(conn)
		before, err := row()
		if err != nil {
			return "", err
		}
		parts := strings.Split(before, "|")
		if len(parts) != 3 {
			return "", fmt.Errorf("invalid execution row")
		}
		data, err := hex.DecodeString(parts[2])
		if err != nil {
			return "", err
		}
		var info persistencepb.WorkflowExecutionInfo
		if err := proto.Unmarshal(data, &info); err != nil || info.StickyTaskQueue != sticky.Name || !proto.Equal(info.StickyScheduleToStartTimeout, timeout) {
			return "", fmt.Errorf("missing persisted sticky binding: %v", err)
		}
		for _, invalid := range []struct {
			namespace, message string
		}{{"", "Namespace not set on request."}, {"bad", "Invalid namespace UUID."}} {
			_, err := history.ResetStickyTaskQueue(ctx, &historyservice.ResetStickyTaskQueueRequest{NamespaceId: invalid.namespace, Execution: execution})
			if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != invalid.message {
				return "", fmt.Errorf("reset namespace %q: %v", invalid.namespace, err)
			}
		}
		for index, request := range []*commonpb.WorkflowExecution{nil, execution, {WorkflowId: id}} {
			if request != nil {
				response, err := history.ResetStickyTaskQueue(ctx, &historyservice.ResetStickyTaskQueueRequest{NamespaceId: ns, Execution: request})
				if err != nil || !proto.Equal(response, &historyservice.ResetStickyTaskQueueResponse{}) {
					return "", fmt.Errorf("reset %d: %v %v", index, response, err)
				}
			}
			state, err := history.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
			if err != nil || !proto.Equal(state.GetExecution(), execution) || !proto.Equal(state.GetTaskQueue(), normal) || fmt.Sprint(state.GetNextEventId()) != parts[1] {
				return "", fmt.Errorf("state after reset %d: %v %v", index, state, err)
			}
			if index == 0 {
				if !state.IsStickyTaskQueueEnabled || !proto.Equal(state.StickyTaskQueue, sticky) || !proto.Equal(state.StickyTaskQueueScheduleToStartTimeout, timeout) {
					return "", fmt.Errorf("missing sticky state before reset")
				}
			} else if state.IsStickyTaskQueueEnabled || state.GetStickyTaskQueue().GetName() != "" || state.StickyTaskQueueScheduleToStartTimeout != nil {
				return "", fmt.Errorf("sticky state not cleared")
			}
			after, err := row()
			if err != nil || before != after {
				return "", fmt.Errorf("reset %d mutated SQL execution: %v", index, err)
			}
		}
		return before, nil
	}
	before, err := reset()
	if err != nil {
		return err
	}
	peers := env.Cluster.PIDs()
	if err := env.Cluster.SwapHistory(ctx, target); err != nil {
		return err
	}
	current := env.Cluster.PIDs()
	for _, service := range cluster.Services {
		if (current[service] != peers[service]) != (service == "history") {
			return fmt.Errorf("unexpected takeover: %v -> %v", peers, current)
		}
	}
	if after, err := row(); err != nil || after != before {
		return fmt.Errorf("takeover changed persisted execution: %v", err)
	}
	task, err = poll(sticky, "restored")
	if err != nil {
		return err
	}
	if err := bind(task); err != nil {
		return err
	}
	if _, err := reset(); err != nil {
		return err
	}
	task, err = poll(normal, "cleared")
	if err != nil {
		return err
	}
	_, err = service.RespondWorkflowTaskCompleted(ctx, &ws.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: "sticky-probe",
		Commands: []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}}}},
	})
	if err != nil {
		return err
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = historyservice.NewHistoryServiceClient(conn).ResetStickyTaskQueue(ctx, &historyservice.ResetStickyTaskQueueRequest{NamespaceId: ns, Execution: execution})
	if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "workflow execution already completed" {
		return fmt.Errorf("closed reset: %v", err)
	}
	return nil
}
