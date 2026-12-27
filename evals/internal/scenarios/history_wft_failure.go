package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/tasktoken"
	"go.temporal.io/server/service/history/consts"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryWFTFailure() Scenario {
	return Scenario{Name: "history_wft_failure", Once: true, Run: runWFTFailure}
}

func runWFTFailure(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	workflow := resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "wft-failure-" + uuid.NewString()}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: workflow.id, TaskQueue: workflow.queue, WorkflowTaskTimeout: time.Minute,
	}, "wft-failure")
	if err != nil {
		return err
	}
	runID := run.GetRunID()
	cause := enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE
	failure := &failurepb.Failure{Message: "worker failed", Source: "eval", FailureInfo: &failurepb.Failure_ApplicationFailureInfo{
		ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{Type: "WorkerFailure"},
	}}
	call := func(stage string, token []byte, expected error) error {
		conn, err := historyConn(context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout)))
		if err != nil {
			return err
		}
		defer conn.Close()
		response, err := history.NewHistoryServiceClient(conn).RespondWorkflowTaskFailed(ctx, &history.RespondWorkflowTaskFailedRequest{
			NamespaceId: workflow.namespaceID, FailedRequest: &ws.RespondWorkflowTaskFailedRequest{
				Namespace: env.Namespace, TaskToken: token, Cause: cause, Identity: "eval-worker", Failure: failure,
			},
		})
		if expected == nil {
			if err != nil || !proto.Equal(response, &history.RespondWorkflowTaskFailedResponse{}) {
				return fmt.Errorf("%s: unexpected response %v, %v", stage, response, err)
			}
		} else if err == nil || !proto.Equal(status.Convert(err).Proto(), serviceerror.ToStatus(expected).Proto()) {
			return fmt.Errorf("%s: got %v, want %v", stage, err, expected)
		}
		fmt.Printf("wft failure stage=%s status=%s\n", stage, status.Code(err))
		return nil
	}
	check := func(stage string, attempt int32, started int64) error {
		conn, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		response, err := history.NewHistoryServiceClient(conn).DescribeMutableState(ctx, &history.DescribeMutableStateRequest{
			NamespaceId: workflow.namespaceID, Execution: workflow.execution(runID),
		})
		if err != nil {
			return err
		}
		state := response.GetDatabaseMutableState()
		info := state.GetExecutionInfo()
		if state.GetNextEventId() != 5 || info.GetWorkflowTaskScheduledEventId() != 5 || info.GetWorkflowTaskStartedEventId() != started || info.GetWorkflowTaskAttempt() != attempt {
			return fmt.Errorf("%s: next=%d scheduled=%d started=%d attempt=%d", stage, state.GetNextEventId(), info.GetWorkflowTaskScheduledEventId(), info.GetWorkflowTaskStartedEventId(), info.GetWorkflowTaskAttempt())
		}
		events, err := workflow.history(ctx, runID)
		if err != nil {
			return err
		}
		visible := 5
		if started != 0 {
			visible++
		}
		if len(events) != visible || events[3].GetEventId() != 4 || events[1].GetWorkflowTaskScheduledEventAttributes() == nil || events[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 {
			return fmt.Errorf("%s: unexpected public history %v", stage, events)
		}
		if events[4].GetEventId() != 5 || events[4].GetWorkflowTaskScheduledEventAttributes().GetAttempt() != attempt || (started != 0 && (events[5].GetEventId() != started || events[5].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 5)) {
			return fmt.Errorf("%s: wrong transient suffix %v", stage, events[4:])
		}
		failed := events[3].GetWorkflowTaskFailedEventAttributes()
		if failed.GetScheduledEventId() != 2 || failed.GetStartedEventId() != 3 || failed.GetIdentity() != "eval-worker" || failed.GetCause() != cause || !proto.Equal(failed.GetFailure(), failure) {
			return fmt.Errorf("%s: unexpected failure %v", stage, failed)
		}
		fmt.Printf("wft failure stage=%s attempt=%d started=%d events=%d\n", stage, attempt, started, len(events))
		return nil
	}
	first, err := workflow.poll(ctx, runID)
	if err != nil {
		return err
	}
	if err := call("malformed", []byte{0xff}, consts.ErrDeserializingToken); err != nil {
		return err
	}
	if err := call("first", first.GetTaskToken(), nil); err != nil {
		return err
	}
	missing := serviceerror.NewNotFound("Workflow task not found.")
	if err := call("replay", first.GetTaskToken(), missing); err != nil {
		return err
	}
	if err := check("scheduled", 2, 0); err != nil {
		return err
	}
	retry, err := workflow.poll(ctx, runID)
	if err != nil {
		return err
	}
	serializer := tasktoken.NewSerializer()
	token, err := serializer.Deserialize(retry.GetTaskToken())
	if err != nil {
		return err
	}
	if token.GetAttempt() != 2 || token.GetScheduledEventId() != 5 || retry.GetStartedEventId() != 6 {
		return fmt.Errorf("unexpected retry attempt=%d scheduled=%d started=%d", token.GetAttempt(), token.GetScheduledEventId(), retry.GetStartedEventId())
	}
	token.Attempt--
	stale, err := serializer.Serialize(token)
	if err != nil {
		return err
	}
	if err := call("wrong-attempt", stale, missing); err != nil {
		return err
	}
	if err := check("retry-intact", 2, 6); err != nil {
		return err
	}
	if err := call("retry", retry.GetTaskToken(), nil); err != nil {
		return err
	}
	if err := check("transient", 3, 0); err != nil {
		return err
	}
	owner := pausedWorkflow{resetWorkflow: workflow, runID: runID}
	if err := owner.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := call("replay-after-takeover", retry.GetTaskToken(), missing); err != nil {
		return err
	}
	return check("takeover", 3, 0)
}
