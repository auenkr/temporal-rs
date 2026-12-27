package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistorySignalWithStart = Scenario{Name: "history_signal_with_start", Once: true, Run: historySignalWithStart}

func historySignalWithStart(ctx context.Context, env *Env) error {
	original := os.Getenv("HISTORY_IMPL")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || (original != cluster.Go && original != cluster.Rust) {
		return fmt.Errorf("requires disposable Actions postgres and Go or Rust History")
	}
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	id, creator, follow := uuid.NewString(), uuid.NewString(), uuid.NewString()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer func() { conn.Close() }()
	history := h.NewHistoryServiceClient(conn)
	request := &ws.SignalWithStartWorkflowExecutionRequest{
		Namespace: env.Namespace, WorkflowId: id, RequestId: creator, SignalName: "create",
		WorkflowType:             &commonpb.WorkflowType{Name: "signal-replay"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		WorkflowExecutionTimeout: durationpb.New(time.Hour), WorkflowRunTimeout: durationpb.New(time.Hour), WorkflowTaskTimeout: durationpb.New(time.Minute),
		WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
	}
	input := &h.SignalWithStartWorkflowExecutionRequest{SignalWithStartRequest: request}
	_, err = history.SignalWithStartWorkflowExecution(ctx, input)
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Namespace not set on request." {
		return fmt.Errorf("missing namespace: %v", err)
	}
	input.NamespaceId = ns
	var runID string
	call := func(requestID, name string) error {
		request.RequestId, request.SignalName = requestID, name
		response, err := history.SignalWithStartWorkflowExecution(ctx, input)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if runID == "" {
			runID = response.RunId
		}
		link := response.GetSignalLink().GetWorkflowEvent()
		ref := link.GetRequestIdRef()
		if runID == "" || response.RunId != runID || response.FirstExecutionRunId != runID || response.Started != (requestID == creator) ||
			link.GetNamespace() != env.Namespace || link.GetWorkflowId() != id || link.GetRunId() != runID || ref.GetRequestId() != requestID || ref.GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			return fmt.Errorf("%s unexpected response %v", name, response)
		}
		fmt.Printf("signal-with-start run=%s request=%s name=%s started=%t\n", runID, requestID, name, response.Started)
		return nil
	}
	if err := call(creator, "create"); err != nil {
		return err
	}
	run := env.Client.GetWorkflow(ctx, id, runID)
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: runID}
	ids := []string{creator, follow}
	slices.Sort(ids)
	check := func(closed bool) (string, error) {
		state, err := history.DescribeMutableState(ctx, &h.DescribeMutableStateRequest{NamespaceId: ns, Execution: execution})
		db := state.GetDatabaseMutableState()
		stored := db.GetSignalRequestedIds()
		slices.Sort(stored)
		next := int64(5)
		if closed {
			next++
		}
		if err != nil || db.GetExecutionState().GetCreateRequestId() != creator || db.GetNextEventId() != next || db.GetExecutionInfo().GetSignalCount() != 2 || !slices.Equal(stored, ids) {
			return "", fmt.Errorf("persisted next=%d requests=%v count=%d: %v", db.GetNextEventId(), stored, db.GetExecutionInfo().GetSignalCount(), err)
		}
		events, err := (resetWorkflow{env: env, id: id}).history(ctx, runID)
		if err != nil || int64(len(events))+1 != next || events[0].GetWorkflowExecutionStartedEventAttributes() == nil || events[2].GetWorkflowTaskScheduledEventAttributes() == nil || (closed && events[4].GetWorkflowExecutionTerminatedEventAttributes() == nil) {
			return "", fmt.Errorf("unexpected history length %d: %v", len(events), err)
		}
		for _, expected := range []struct {
			index         int
			request, name string
		}{{1, creator, "create"}, {3, follow, "follow"}} {
			event := events[expected.index]
			attrs := event.GetWorkflowExecutionSignaledEventAttributes()
			if event.EventId != int64(expected.index+1) || attrs.GetRequestId() != expected.request || attrs.GetSignalName() != expected.name {
				return "", fmt.Errorf("signal mismatch: %v", event)
			}
		}
		rows, err := repairRows(ctx, ns, run, `SELECT signal_id FROM signals_requested_sets WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid) ORDER BY signal_id COLLATE "C";`)
		if err != nil || rows != strings.Join(ids, "\n") {
			return "", fmt.Errorf("SQL signal IDs %q: %v", rows, err)
		}
		snapshot, err := repairRows(ctx, ns, run, `SELECT db_record_version,next_event_id,encode(data,'hex'),encode(state,'hex') FROM executions e
			WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid)
			AND (SELECT count(*) FROM executions WHERE namespace_id=e.namespace_id AND workflow_id=e.workflow_id)=1
			AND EXISTS (SELECT 1 FROM current_executions c WHERE c.namespace_id=e.namespace_id AND c.workflow_id=e.workflow_id AND c.run_id=e.run_id);`)
		if err != nil || snapshot == "" {
			return "", fmt.Errorf("expected exactly one run with current pointer: %v", err)
		}
		return snapshot, nil
	}
	if err := call(creator, "create"); err != nil {
		return err
	}
	if err := call(follow, "follow"); err != nil {
		return err
	}
	for _, closed := range []bool{false, true} {
		target := cluster.Go
		if closed {
			if err := env.Client.TerminateWorkflow(ctx, id, runID, "replay closed"); err != nil {
				return err
			}
			target = original
		}
		before, err := check(closed)
		if err != nil {
			return err
		}
		owner, err := inspectRun(ctx, ns, run)
		if err != nil {
			return err
		}
		for phase := range 2 {
			if phase == 1 {
				peers := env.Cluster.PIDs()
				conn.Close()
				if err := env.Cluster.SwapHistory(ctx, target); err != nil {
					return err
				}
				current := env.Cluster.PIDs()
				for _, service := range cluster.Services {
					if (peers[service] != current[service]) != (service == "history") {
						return fmt.Errorf("unexpected peer change %v -> %v", peers, current)
					}
				}
				fresh, err := historyConn(ctx)
				if err != nil {
					return err
				}
				conn = fresh
				history = h.NewHistoryServiceClient(conn)
			}
			if err := call(follow, "follow"); err != nil {
				return err
			}
			if err := call(creator, "create"); err != nil {
				return err
			}
			after, err := check(closed)
			if err != nil || after != before {
				return fmt.Errorf("closed=%t phase=%d replay altered persistence: %v", closed, phase, err)
			}
		}
		current, err := inspectRun(ctx, ns, run)
		if err != nil || current.shard != owner.shard || current.epoch <= owner.epoch {
			return fmt.Errorf("ownership range %d -> %d: %v", owner.epoch, current.epoch, err)
		}
	}
	return nil
}
