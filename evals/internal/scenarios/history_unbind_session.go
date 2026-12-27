package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	sessionpb "go.temporal.io/api/session/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryUnbindSession(original string) Scenario {
	return Scenario{Name: "history_unbind_session", Once: true, Run: func(ctx context.Context, env *Env) error {
		return sessionProbe(ctx, env, original, false)
	}}
}

func sessionProbe(ctx context.Context, env *Env, original string, baseline bool) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	workflow := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "session-" + uuid.NewString()}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: workflow.id, TaskQueue: workflow.queue, WorkflowTaskTimeout: time.Minute,
	}, "unbind-session")
	if err != nil {
		return err
	}
	probe := pausedWorkflow{resetWorkflow: workflow, runID: run.GetRunID()}
	return probe.unbindSession(ctx, original, baseline)
}

func (w pausedWorkflow) unbindSession(ctx context.Context, original string, baseline bool) error {
	worker := "session-worker-" + uuid.NewString()
	requestID := uuid.NewString()
	call := func(stage, namespaceID, runID, queue string, want error) error {
		conn, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		response, err := history.NewHistoryServiceClient(conn).UnbindSession(ctx, &history.UnbindSessionRequest{
			NamespaceId: namespaceID, Execution: w.execution(runID), WorkerQueue: queue,
		})
		if want == nil {
			if err != nil || !proto.Equal(response, &history.UnbindSessionResponse{}) {
				return fmt.Errorf("%s: unexpected response %v, %v", stage, response, err)
			}
		} else if err == nil || !proto.Equal(status.Convert(err).Proto(), serviceerror.ToStatus(want).Proto()) {
			return fmt.Errorf("%s: got %v, want %v", stage, err, want)
		}
		fmt.Printf("session probe stage=%s code=%s\n", stage, status.Code(err))
		return nil
	}
	check := func(stage string, bound bool) error {
		conn, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		response, err := history.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &history.DescribeMutableStateRequest{
			NamespaceId: w.namespaceID, Execution: w.execution(w.runID),
		})
		if err != nil {
			return fmt.Errorf("%s: %w", stage, err)
		}
		state := response.GetDatabaseMutableState()
		info := state.GetExecutionInfo()
		queue := ""
		if bound {
			queue = worker
		}
		if (info.GetSessionState() != nil) != bound || info.GetSessionState().GetExclusiveWorker() || info.GetStickyTaskQueue() != queue || info.GetStickyScheduleToStartTimeout() != nil {
			return fmt.Errorf("%s: session=%v sticky=%q timeout=%v", stage, info.GetSessionState(), info.GetStickyTaskQueue(), info.GetStickyScheduleToStartTimeout())
		}
		if state.GetNextEventId() != 4 || info.GetWorkflowTaskScheduledEventId() != 2 || info.GetWorkflowTaskStartedEventId() != 3 || info.GetWorkflowTaskRequestId() != requestID {
			return fmt.Errorf("%s: next=%d scheduled=%d started=%d request=%q", stage, state.GetNextEventId(), info.GetWorkflowTaskScheduledEventId(), info.GetWorkflowTaskStartedEventId(), info.GetWorkflowTaskRequestId())
		}
		events, err := w.history(ctx, w.runID)
		if err != nil {
			return err
		}
		if len(events) != 3 {
			return fmt.Errorf("%s: expected three events, got %d", stage, len(events))
		}
		start := events[2].GetWorkflowTaskStartedEventAttributes()
		if start.GetScheduledEventId() != 2 || start.GetRequestId() != requestID || !proto.Equal(start.GetSessionInfo(), &sessionpb.SessionInfo{WorkerQueue: worker}) {
			return fmt.Errorf("%s: unexpected recorded binding %v", stage, start)
		}
		fmt.Printf("session probe stage=%s bound=%t events=%d\n", stage, bound, len(events))
		return nil
	}
	if err := call("missing-namespace", "", w.runID, worker, serviceerror.NewInvalidArgument("Namespace not set on request.")); err != nil {
		return err
	}
	if err := call("already-unbound", w.namespaceID, w.runID, "", nil); err != nil {
		return err
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	started, err := history.NewHistoryServiceClient(conn).RecordWorkflowTaskStarted(ctx, &history.RecordWorkflowTaskStartedRequest{
		NamespaceId: w.namespaceID, WorkflowExecution: w.execution(w.runID), ScheduledEventId: 2, RequestId: requestID,
		PollRequest: &ws.PollWorkflowTaskQueueRequest{
			Namespace: w.env.Namespace, Identity: "eval", WorkerInstanceKey: worker,
			TaskQueue: &taskqueuepb.TaskQueue{Name: w.queue, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			SessionOptions: &sessionpb.WorkerSessionOptions{Admission: &sessionpb.WorkerSessionOptions_MultiSession{
				MultiSession: &sessionpb.MultiSessionOptions{},
			}},
		},
	})
	conn.Close()
	if err != nil || started.GetStartedEventId() != 3 {
		return fmt.Errorf("bind workflow: %v, %v", started, err)
	}
	if err := check("bound", true); err != nil {
		return err
	}
	if err := call("wrong-queue", w.namespaceID, w.runID, "other", nil); err != nil {
		return err
	}
	if err := check("preserved", true); err != nil {
		return err
	}
	for index, owner := range []string{cluster.Go, original} {
		if baseline {
			break
		}
		if err := w.swapHistory(ctx, owner); err != nil {
			return err
		}
		if err := check(fmt.Sprintf("reopen-%d", index), true); err != nil {
			return err
		}
	}
	if err := call("release", w.namespaceID, w.runID, worker, nil); err != nil {
		return err
	}
	if err := check("cleared", false); err != nil {
		return err
	}
	if err := call("replay", w.namespaceID, "", worker, nil); err != nil {
		return err
	}
	if baseline {
		if err := check("replay", false); err != nil {
			return err
		}
		return w.env.Client.TerminateWorkflow(ctx, w.id, w.runID, "session probe")
	}
	if err := w.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := check("cleared-go", false); err != nil {
		return err
	}
	if err := w.env.Client.TerminateWorkflow(ctx, w.id, w.runID, "session probe"); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, original); err != nil {
		return err
	}
	return call("closed", w.namespaceID, w.runID, worker, consts.ErrWorkflowCompleted)
}
