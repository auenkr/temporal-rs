package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func stickyLoss(ctx context.Context, env *Env, ns string, execution *commonpb.WorkflowExecution, target string, normal, sticky *tq.TaskQueue,
	poll func(*tq.TaskQueue, string) (*ws.PollWorkflowTaskQueueResponse, error), bind func(*ws.PollWorkflowTaskQueueResponse) error,
) error {
	id := execution.WorkflowId
	read := func() (*persistencepb.WorkflowExecutionInfo, error) {
		row, err := chainSQL(ctx, id, `SELECT encode(data,'hex') FROM executions WHERE workflow_id=:'wid';`)
		if err != nil {
			return nil, err
		}
		data, err := hex.DecodeString(row)
		if err != nil {
			return nil, err
		}
		var info persistencepb.WorkflowExecutionInfo
		if err := proto.Unmarshal(data, &info); err != nil {
			return nil, err
		}
		return &info, nil
	}
	if err := env.Client.SignalWorkflow(ctx, id, execution.RunId, "unattended", nil); err != nil {
		return err
	}
	pending, err := read()
	if err != nil {
		return err
	}
	scheduled := pending.WorkflowTaskScheduledEventId
	if pending.StickyTaskQueue != sticky.Name || pending.StickyScheduleToStartTimeout.AsDuration() != 30*time.Second || scheduled <= 0 || pending.WorkflowTaskStartedEventId != 0 {
		return fmt.Errorf("no pending sticky task before takeover: %d", scheduled)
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
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	state := func() (*historyservice.GetMutableStateResponse, error) {
		return history.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
	}
	inherited, err := state()
	if err != nil || !proto.Equal(inherited.GetExecution(), execution) || !proto.Equal(inherited.GetStickyTaskQueue(), sticky) || inherited.GetNextEventId() != scheduled+1 {
		return fmt.Errorf("replacement did not inherit pending sticky task %d: %v %v", scheduled, inherited, err)
	}
	deadline := time.Now().Add(50 * time.Second)
	for {
		info, err := read()
		if err != nil {
			return err
		}
		if info.StickyTaskQueue == "" && info.StickyScheduleToStartTimeout == nil && info.WorkflowTaskScheduledEventId == scheduled+2 && info.WorkflowTaskStartedEventId == 0 {
			break
		}
		if time.Now().After(deadline) || !proto.Equal(info, pending) {
			return fmt.Errorf("expected normal replacement of %d, got %d sticky=%q", scheduled, info.WorkflowTaskScheduledEventId, info.StickyTaskQueue)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	cleared, err := state()
	if err != nil || cleared.GetNextEventId() != scheduled+3 || cleared.GetIsStickyTaskQueueEnabled() || cleared.GetStickyTaskQueue().GetName() != "" || cleared.GetStickyTaskQueueScheduleToStartTimeout() != nil {
		return fmt.Errorf("timeout did not clear sticky routing: %v %v", cleared, err)
	}
	task, err := poll(normal, "")
	if err != nil {
		return err
	}
	events := task.GetHistory().GetEvents()
	if int64(len(events)) != scheduled+3 || task.StartedEventId != scheduled+3 {
		return fmt.Errorf("unexpected timeout replay size %d for scheduled %d", len(events), scheduled)
	}
	timed := events[scheduled].GetWorkflowTaskTimedOutEventAttributes()
	delay := events[scheduled].GetEventTime().AsTime().Sub(events[scheduled-1].GetEventTime().AsTime())
	if !proto.Equal(events[scheduled-1].GetWorkflowTaskScheduledEventAttributes().GetTaskQueue(), sticky) ||
		timed.GetScheduledEventId() != scheduled || timed.GetStartedEventId() != 0 || timed.GetTimeoutType() != enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START || delay < 29*time.Second ||
		!proto.Equal(events[scheduled+1].GetWorkflowTaskScheduledEventAttributes().GetTaskQueue(), normal) || events[scheduled+2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != scheduled+2 {
		return fmt.Errorf("wrong sticky timeout chain: %v delay=%v", timed, delay)
	}
	if err := bind(task); err != nil {
		return err
	}
	fallback, err := poll(normal, "worker-lost")
	if err != nil {
		return err
	}
	replay := fallback.GetHistory().GetEvents()
	if fallback.StartedEventId != task.StartedEventId+4 || int64(len(replay)) != fallback.StartedEventId ||
		!proto.Equal(replay[len(replay)-2].GetWorkflowTaskScheduledEventAttributes().GetTaskQueue(), sticky) ||
		replay[len(replay)-1].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != fallback.StartedEventId-1 {
		return fmt.Errorf("worker loss should start original sticky schedule on normal queue, got started=%d", fallback.StartedEventId)
	}
	started, err := read()
	if err != nil || started.StickyTaskQueue != "" || started.StickyScheduleToStartTimeout != nil || started.WorkflowTaskStartedEventId != fallback.StartedEventId {
		return fmt.Errorf("normal start did not persist cleared sticky state: %v", err)
	}
	fmt.Printf("%s inherited sticky schedule=%d timeout=%v normal start=%d immediate fallback=%d\n", target, scheduled, delay, task.StartedEventId, fallback.StartedEventId)
	return env.Client.TerminateWorkflow(ctx, id, execution.RunId, "sticky loss probe finished")
}
