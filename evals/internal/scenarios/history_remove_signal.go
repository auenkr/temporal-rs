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
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	h "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var HistoryRemoveSignal = Scenario{Name: "history_remove_signal", Once: true, Run: historyRemoveSignal}

const signalBacklinksName = "history_signal_backlinks"

var HistorySignalBacklinks = Scenario{Name: signalBacklinksName, Once: true, Run: historyRemoveSignal}

func historyRemoveSignal(ctx context.Context, env *Env) error {
	backlinks := os.Getenv("EVALS_SCENARIO") == signalBacklinksName
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	id := uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowRunTimeout: 5 * time.Minute}, waitWorkflow)
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := h.NewHistoryServiceClient(conn)
	first, other := uuid.NewString(), uuid.NewString()
	signal := func(requestID string) error {
		response, err := history.SignalWorkflowExecution(ctx, &h.SignalWorkflowExecutionRequest{
			NamespaceId: ns, SignalRequest: &ws.SignalWorkflowExecutionRequest{
				Namespace: env.Namespace, WorkflowExecution: execution, SignalName: finishSignal, RequestId: requestID,
			},
		})
		if err != nil || response.GetLink().GetWorkflowEvent().GetRequestIdRef().GetRequestId() != requestID {
			return fmt.Errorf("signal %s link=%v: %v", requestID, response.GetLink(), err)
		}
		return nil
	}
	var saved string
	check := func(events []string, ids ...string) error {
		if backlinks {
			ids = nil
		}
		slices.Sort(ids)
		rows, err := repairRows(ctx, ns, run, `SELECT signal_id FROM signals_requested_sets WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid) ORDER BY signal_id COLLATE "C";`)
		if err != nil || rows != strings.Join(ids, "\n") {
			return fmt.Errorf("requested set %q want %v: %v", rows, ids, err)
		}
		state, err := history.DescribeMutableState(ctx, &h.DescribeMutableStateRequest{NamespaceId: ns, Execution: execution})
		db := state.GetDatabaseMutableState()
		if backlinks && err == nil {
			if err := checkSignalBacklinks(ctx, ns, run, db, events, &saved); err != nil {
				return err
			}
		}
		stored := db.GetSignalRequestedIds()
		slices.Sort(stored)
		if err != nil || !slices.Equal(stored, ids) || db.GetExecutionInfo().GetSignalCount() != int64(len(events)) || db.GetExecutionInfo().GetWorkflowTaskScheduledEventId() != 2 || db.GetNextEventId() != int64(len(events)+3) {
			return fmt.Errorf("mutable state ids=%v next=%d signals=%d: %v", stored, db.GetNextEventId(), db.GetExecutionInfo().GetSignalCount(), err)
		}
		actual, err := (resetWorkflow{env: env, id: id}).history(ctx, run.GetRunID())
		if err != nil || len(actual) != len(events)+2 {
			return fmt.Errorf("unexpected event count %d: %v", len(actual), err)
		}
		for index, want := range events {
			event := actual[index+2]
			attrs := event.GetWorkflowExecutionSignaledEventAttributes()
			if event.EventId != int64(index+3) || attrs.GetSignalName() != finishSignal || attrs.GetRequestId() != want {
				return fmt.Errorf("unexpected signal %v want %s", event, want)
			}
		}
		fmt.Printf("run=%s signal events=%v requested=%v\n", run.GetRunID(), events, ids)
		return nil
	}
	remove := func(namespace string, target *commonpb.WorkflowExecution, requestID string, code codes.Code, message string) error {
		_, err := history.RemoveSignalMutableState(ctx, &h.RemoveSignalMutableStateRequest{NamespaceId: namespace, WorkflowExecution: target, RequestId: requestID})
		if status.Code(err) != code || status.Convert(err).Message() != message {
			return fmt.Errorf("remove %s expected %s %q: %v", requestID, code, message, err)
		}
		if code == codes.NotFound {
			if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.NotFound); !ok {
				return fmt.Errorf("expected typed NotFound: %v", err)
			}
		}
		return nil
	}
	for _, requestID := range []string{first, other, first} {
		if err := signal(requestID); err != nil {
			return err
		}
	}
	events := []string{first, other}
	if err := check(events, first, other); err != nil {
		return err
	}
	if err := remove("", execution, first, codes.InvalidArgument, "Namespace not set on request."); err != nil {
		return err
	}
	missing := &commonpb.WorkflowExecution{WorkflowId: id, RunId: uuid.NewString()}
	if err := remove(ns, missing, first, codes.NotFound, fmt.Sprintf("workflow execution not found for workflow ID %q and run ID %q", id, missing.RunId)); err != nil {
		return err
	}
	if err := remove(ns, execution, uuid.NewString(), codes.OK, ""); err != nil {
		return err
	}
	if err := check(events, first, other); err != nil {
		return err
	}
	for range 2 {
		if err := remove(ns, execution, first, codes.OK, ""); err != nil {
			return err
		}
		if err := check(events, other); err != nil {
			return err
		}
	}
	owner := inspectRun
	if backlinks {
		owner = signalOwner
	}
	before, err := owner(ctx, ns, run)
	if err != nil {
		return err
	}
	peers := env.Cluster.PIDs()
	if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	current := env.Cluster.PIDs()
	for _, service := range cluster.Services {
		if (peers[service] != current[service]) != (service == "history") {
			return fmt.Errorf("wrong peers swapped: %v -> %v", peers, current)
		}
	}
	fresh, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer fresh.Close()
	history = h.NewHistoryServiceClient(fresh)
	if err := check(events, other); err != nil {
		return err
	}
	after, err := owner(ctx, ns, run)
	if err != nil || after.shard != before.shard || after.epoch <= before.epoch {
		return fmt.Errorf("ownership %d -> %d: %v", before.epoch, after.epoch, err)
	}
	for _, requestID := range []string{other, first, first} {
		if err := signal(requestID); err != nil {
			return err
		}
	}
	if !backlinks {
		events = append(events, first)
	}
	if err := check(events, first, other); err != nil {
		return err
	}
	if err := env.Client.TerminateWorkflow(ctx, id, run.GetRunID(), "signal removal"); err != nil {
		return err
	}
	if err := env.Cluster.SwapHistory(ctx, os.Getenv("HISTORY_IMPL")); err != nil {
		return err
	}
	closed, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer closed.Close()
	history = h.NewHistoryServiceClient(closed)
	return remove(ns, execution, first, codes.NotFound, "workflow execution already completed")
}
