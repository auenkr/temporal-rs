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
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryTaskRefresh = Scenario{Name: "history_task_refresh", Once: true, Run: historyTaskRefresh}

func historyTaskRefresh(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	namespace, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := namespace.GetNamespaceInfo().GetId()
	if os.Getenv("VERIFY_DELAYED_REBUILD") == "true" {
		return verifyDelayedRebuild(ctx, env, ns)
	}
	id := "refresh-" + uuid.NewString()
	if _, err := chainSQL(ctx, id, `CREATE TABLE eval_refresh_tasks (data bytea NOT NULL);
CREATE FUNCTION eval_capture_refresh() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO eval_refresh_tasks VALUES (NEW.data); RETURN NEW; END; $$;
CREATE TRIGGER eval_capture_refresh AFTER INSERT ON transfer_tasks FOR EACH ROW EXECUTE FUNCTION eval_capture_refresh();`); err != nil {
		return err
	}
	start := func(name string, delay time.Duration) (client.WorkflowRun, error) {
		return env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: name, TaskQueue: name, StartDelay: delay, WorkflowRunTimeout: time.Hour}, completeWorkflow, name)
	}
	delayed, err := start(id+"-delayed", 10*time.Minute)
	if err != nil {
		return err
	}
	run, err := start(id, 0)
	if err != nil {
		return err
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}
	probe := resetWorkflow{env: env, namespaceID: ns, id: id, queue: id}
	for phase := range 2 {
		if phase == 1 {
			before := env.Cluster.PIDs()
			if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
				return err
			}
			after := env.Cluster.PIDs()
			for _, service := range cluster.Services {
				if (before[service] != after[service]) != (service == "history") {
					return fmt.Errorf("unexpected takeover %v -> %v", before, after)
				}
			}
		}
		conn, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		history := h.NewHistoryServiceClient(conn)
		verify := func(namespace string, target *commonpb.WorkflowExecution) error {
			response, err := history.VerifyFirstWorkflowTaskScheduled(ctx, &h.VerifyFirstWorkflowTaskScheduledRequest{NamespaceId: namespace, WorkflowExecution: target})
			if err == nil && !proto.Equal(response, &h.VerifyFirstWorkflowTaskScheduledResponse{}) {
				return fmt.Errorf("unexpected verification response %v", response)
			}
			return err
		}
		refresh := func(namespace string, target *commonpb.WorkflowExecution, minimum int64) error {
			response, err := history.RefreshWorkflowTasks(ctx, &h.RefreshWorkflowTasksRequest{NamespaceId: namespace, Request: &adminservice.RefreshWorkflowTasksRequest{NamespaceId: namespace, Execution: target, MinNamespaceConfigVersion: minimum}})
			if err == nil && !proto.Equal(response, &h.RefreshWorkflowTasksResponse{}) {
				return fmt.Errorf("unexpected refresh response %v", response)
			}
			return err
		}
		initial, err := readRepair(ctx, ns, run)
		if err != nil || initial.next != 3 || initial.info.WorkflowTaskScheduledEventId != 2 {
			return fmt.Errorf("expected pending task 2: %v", err)
		}
		for _, check := range []struct {
			err  error
			want string
		}{
			{verify("", nil), "Namespace not set on request."},
			{verify(ns, nil), "WorkflowExecution not set on request."},
			{verify("bad", execution), "Invalid namespace UUID."},
			{refresh("", execution, 0), "Missing namespace UUID."},
			{refresh("bad", execution, 0), "Invalid namespace UUID."},
		} {
			if status.Code(check.err) != codes.InvalidArgument || status.Convert(check.err).Message() != check.want {
				return fmt.Errorf("expected InvalidArgument %q: %v", check.want, check.err)
			}
		}
		missing := &commonpb.WorkflowExecution{WorkflowId: id, RunId: uuid.NewString()}
		for _, callErr := range []error{verify(ns, missing), refresh(ns, missing, 0)} {
			if status.Code(callErr) != codes.NotFound {
				return fmt.Errorf("missing run: %v", callErr)
			}
		}
		err = verify(ns, &commonpb.WorkflowExecution{WorkflowId: delayed.GetID(), RunId: delayed.GetRunID()})
		if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.WorkflowNotReady); !ok || status.Convert(err).Message() != "Workflow state is not ready to handle the request." {
			return fmt.Errorf("delayed first task: %v", err)
		}
		closed, err := start(id+"-closed-"+uuid.NewString(), 10*time.Minute)
		if err != nil {
			return err
		}
		if err := env.Client.TerminateWorkflow(ctx, closed.GetID(), closed.GetRunID(), "closed before first task"); err != nil {
			return err
		}
		closedExecution := &commonpb.WorkflowExecution{WorkflowId: closed.GetID(), RunId: closed.GetRunID()}
		if err := verify(ns, closedExecution); err != nil {
			return fmt.Errorf("closed before first task: %w", err)
		}
		if err := refresh(ns, closedExecution, 0); err != nil {
			return fmt.Errorf("closed refresh: %w", err)
		}
		closedRow, err := readRepair(ctx, ns, closed)
		if err != nil || closedRow.next != 3 || closedRow.info.WorkflowTaskScheduledEventId != 0 {
			return fmt.Errorf("closed refresh scheduled work: next=%d err=%v", closedRow.next, err)
		}
		err = refresh(ns, execution, 1<<60)
		if status.Code(err) != codes.Unavailable || !strings.HasPrefix(status.Convert(err).Message(), "namespace "+env.Namespace+" is at config version ") || !strings.HasSuffix(status.Convert(err).Message(), "below the required 1152921504606846976") {
			return fmt.Errorf("stale namespace configuration: %v", err)
		}
		for index, target := range []*commonpb.WorkflowExecution{execution, {WorkflowId: id}} {
			if err := verify(ns, target); err != nil {
				return err
			}
			before, err := readRepair(ctx, ns, run)
			if err != nil || before.version != initial.version+int64(index) || before.next != initial.next {
				return fmt.Errorf("verification or rejection wrote execution: %v", err)
			}
			if err := refresh(ns, target, 0); err != nil {
				return err
			}
			after, err := readRepair(ctx, ns, run)
			if err != nil || after.version != before.version+1 || after.next != 3 || after.info.WorkflowTaskScheduledEventId != 2 || after.info.WorkflowTaskStartedEventId != 0 || !proto.Equal(after.info.VersionHistories, initial.info.VersionHistories) {
				return fmt.Errorf("refresh changed pending history or missed passive write: version %d -> %d next=%d: %v", before.version, after.version, after.next, err)
			}
			if err := checkRefreshTransfers(ctx, ns, execution, 2+phase*2+index); err != nil {
				return err
			}
		}
		if phase == 1 {
			if err := probe.completeTask(ctx, run.GetRunID(), true); err != nil {
				return err
			}
			if err := verify(ns, execution); err != nil {
				return err
			}
			if err := refresh(ns, execution, 0); err != nil {
				return err
			}
		}
	}
	events, err := probe.history(ctx, run.GetRunID())
	if err != nil || len(events) != 5 || events[0].GetWorkflowExecutionStartedEventAttributes() == nil || events[1].GetWorkflowTaskScheduledEventAttributes().GetAttempt() != 1 || events[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 || events[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 || events[3].GetWorkflowTaskCompletedEventAttributes().GetScheduledEventId() != 2 || events[4].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 4 {
		return fmt.Errorf("expected one linked task and one completion: %v %v", events, err)
	}
	if err := checkRefreshTransfers(ctx, ns, execution, 5); err != nil {
		return err
	}
	return env.Client.TerminateWorkflow(ctx, delayed.GetID(), delayed.GetRunID(), "delayed verification complete")
}

func checkRefreshTransfers(ctx context.Context, ns string, execution *commonpb.WorkflowExecution, want int) error {
	rows, err := chainSQL(ctx, execution.WorkflowId, `SELECT encode(data,'hex') FROM eval_refresh_tasks WHERE position(convert_to(:'wid','UTF8') IN data)>0;`)
	if err != nil {
		return err
	}
	seen := make(map[int64]bool)
	for _, raw := range strings.Fields(rows) {
		data, err := hex.DecodeString(raw)
		if err != nil {
			return err
		}
		var task persistencepb.TransferTaskInfo
		if err := proto.Unmarshal(data, &task); err != nil {
			return err
		}
		if task.TaskType != enums.TASK_TYPE_TRANSFER_WORKFLOW_TASK {
			continue
		}
		if task.NamespaceId != ns || task.WorkflowId != execution.WorkflowId || task.RunId != execution.RunId || task.TaskQueue != execution.WorkflowId || task.ScheduledEventId != 2 || task.TaskId <= 0 || seen[task.TaskId] {
			return fmt.Errorf("unexpected regenerated task %v", &task)
		}
		seen[task.TaskId] = true
	}
	if len(seen) != want {
		return fmt.Errorf("got %d persisted transfers, expected %d", len(seen), want)
	}
	fmt.Printf("workflow=%s unique transfers=%d scheduled=2\n", execution.WorkflowId, want)
	return nil
}
