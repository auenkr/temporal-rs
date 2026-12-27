package scenarios

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryWorkflowPause(original string) Scenario {
	return Scenario{Name: "history_workflow_pause", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		workflow := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "pause-" + uuid.NewString()}
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflow.id, TaskQueue: workflow.queue}, "pause-direct")
		if err != nil {
			return err
		}
		probe := pausedWorkflow{resetWorkflow: workflow, runID: run.GetRunID()}
		for index, owner := range []string{cluster.Go, original} {
			if err := probe.directPauseRound(ctx, index, owner); err != nil {
				return fmt.Errorf("pause round %d: %w", index, err)
			}
		}
		return nil
	}}
}

func (w pausedWorkflow) directPauseRound(ctx context.Context, index int, owner string) error {
	requestID := fmt.Sprintf("pause-%d", index)
	runID := w.runID
	if index == 1 {
		runID = ""
	}
	call := func(stage string, pause bool, id, reason string, want error) error {
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		service := history.NewHistoryServiceClient(conn)
		if pause {
			response, callErr := service.PauseWorkflowExecution(ctx, &history.PauseWorkflowExecutionRequest{
				NamespaceId: w.namespaceID, PauseRequest: &ws.PauseWorkflowExecutionRequest{
					Namespace: w.env.Namespace, WorkflowId: w.id, RunId: runID, Identity: "eval", Reason: reason, RequestId: id,
				},
			})
			if callErr == nil && !proto.Equal(response, &history.PauseWorkflowExecutionResponse{}) {
				return fmt.Errorf("%s: unexpected pause response %v", stage, response)
			}
			err = callErr
		} else {
			response, callErr := service.UnpauseWorkflowExecution(ctx, &history.UnpauseWorkflowExecutionRequest{
				NamespaceId: w.namespaceID, UnpauseRequest: &ws.UnpauseWorkflowExecutionRequest{
					Namespace: w.env.Namespace, WorkflowId: w.id, RunId: runID, Identity: "eval", Reason: reason, RequestId: id,
				},
			})
			if callErr == nil && !proto.Equal(response, &history.UnpauseWorkflowExecutionResponse{}) {
				return fmt.Errorf("%s: unexpected unpause response %v", stage, response)
			}
			err = callErr
		}
		if (err == nil) != (want == nil) || (want != nil && !proto.Equal(status.Convert(err).Proto(), serviceerror.ToStatus(want).Proto())) {
			return fmt.Errorf("%s: got %v, want %v", stage, err, want)
		}
		fmt.Printf("workflow pause round=%d stage=%s code=%s\n", index, stage, status.Code(err))
		return nil
	}
	tooLong := strings.Repeat("x", 1001)
	invalid := serviceerror.NewInvalidArgument("reason is too long.")
	conflict := serviceerror.NewFailedPrecondition("workflow is already paused.")
	notPaused := serviceerror.NewFailedPrecondition("workflow is not paused.")
	if err := call("invalid-pause", true, requestID, tooLong, invalid); err != nil {
		return err
	}
	if err := call("pause", true, requestID, "hold", nil); err != nil {
		return err
	}
	if err := call("conflict", true, "different", "replace", conflict); err != nil {
		return err
	}
	if err := w.checkDirectPause(ctx, index, requestID, true); err != nil {
		return err
	}
	if err := w.swapHistory(ctx, owner); err != nil {
		return err
	}
	if err := call("replay", true, requestID, "changed", nil); err != nil {
		return err
	}
	if err := call("empty-id", true, "", "replace", conflict); err != nil {
		return err
	}
	if err := call("invalid-unpause", false, requestID, tooLong, invalid); err != nil {
		return err
	}
	if err := w.checkDirectPause(ctx, index, requestID, true); err != nil {
		return err
	}
	if err := call("unpause", false, "release-"+requestID, "resume", nil); err != nil {
		return err
	}
	if err := call("unpause-again", false, "release-"+requestID, "resume", notPaused); err != nil {
		return err
	}
	return w.checkDirectPause(ctx, index, requestID, false)
}

func (w pausedWorkflow) checkDirectPause(ctx context.Context, index int, requestID string, paused bool) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	response, err := history.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &history.DescribeMutableStateRequest{
		NamespaceId: w.namespaceID, Execution: w.execution(w.runID),
	})
	if err != nil {
		return err
	}
	events, err := w.history(ctx, w.runID)
	if err != nil {
		return err
	}
	base := 2 + 4*index
	count := base + 2
	wantStatus := enumspb.WORKFLOW_EXECUTION_STATUS_PAUSED
	var scheduled int64
	if !paused {
		count += 2
		wantStatus = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
		scheduled = int64(count)
	}
	database := response.GetDatabaseMutableState()
	info := database.GetExecutionInfo()
	if len(events) != count || database.GetNextEventId() != int64(count+1) || database.GetExecutionState().GetStatus() != wantStatus || info.GetWorkflowTaskScheduledEventId() != scheduled || info.GetWorkflowTaskStartedEventId() != 0 || info.GetWorkflowTaskAttempt() != 1 {
		return fmt.Errorf("paused=%t events=%d next=%d status=%v scheduled=%d started=%d attempt=%d", paused, len(events), database.GetNextEventId(), database.GetExecutionState().GetStatus(), info.GetWorkflowTaskScheduledEventId(), info.GetWorkflowTaskStartedEventId(), info.GetWorkflowTaskAttempt())
	}
	failed := events[base].GetWorkflowTaskFailedEventAttributes()
	if failed.GetScheduledEventId() != int64(base) || failed.GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED {
		return fmt.Errorf("unexpected task failure: %v", events[base])
	}
	held := events[base+1].GetWorkflowExecutionPausedEventAttributes()
	if held.GetRequestId() != requestID || held.GetReason() != "hold" || held.GetIdentity() != "eval" || !events[base+1].GetWorkerMayIgnore() {
		return fmt.Errorf("unexpected pause event: %v", events[base+1])
	}
	metadata := info.GetPauseInfo()
	if paused {
		if metadata.GetReason() != "hold" || metadata.GetIdentity() != "eval" || metadata.GetRequestId() != requestID || metadata.GetPauseTime() == nil || !proto.Equal(metadata.GetPauseTime(), events[base+1].GetEventTime()) {
			return fmt.Errorf("unexpected persisted pause: %v", metadata)
		}
	} else {
		resumed := events[base+2].GetWorkflowExecutionUnpausedEventAttributes()
		if metadata != nil || resumed.GetRequestId() != "release-"+requestID || resumed.GetIdentity() != "eval" || resumed.GetReason() != "resume" || !events[base+2].GetWorkerMayIgnore() || events[base+3].GetWorkflowTaskScheduledEventAttributes().GetAttempt() != 1 {
			return fmt.Errorf("unexpected resume: %v %v %v", metadata, events[base+2], events[base+3])
		}
	}
	fmt.Printf("workflow pause round=%d paused=%t events=%d scheduled=%d\n", index, paused, count, scheduled)
	return nil
}
