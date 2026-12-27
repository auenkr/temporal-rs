package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var HistoryDelete = Scenario{Name: "history_delete", Once: true, Run: historyDelete}

func historyDelete(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	description, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := description.NamespaceInfo.Id
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	rows := func(execution *commonpb.WorkflowExecution, primary, visibility string) error {
		for _, check := range []struct{ db, query, want string }{
			{"DBNAME", `SELECT (SELECT count(*) FROM executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND workflow_id=:'wf' AND run_id=decode(replace(:'run','-',''),'hex')),(SELECT count(*) FROM current_executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND workflow_id=:'wf' AND run_id=decode(replace(:'run','-',''),'hex'));`, primary},
			{"VISIBILITY_DBNAME", `SELECT count(*) FROM executions_visibility WHERE namespace_id=:'ns' AND workflow_id=:'wf' AND run_id=:'run';`, visibility},
		} {
			cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", os.Getenv(check.db), "-v", "ns="+ns, "-v", "wf="+execution.WorkflowId, "-v", "run="+execution.RunId)
			cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
			cmd.Stdin = strings.NewReader(check.query)
			out, err := cmd.CombinedOutput()
			if err != nil || strings.TrimSpace(string(out)) != check.want {
				return fmt.Errorf("%s %s got %q want %s: %v", check.db, execution.RunId, out, check.want, err)
			}
		}
		fmt.Printf("persisted %s primary=%s visibility=%s\n", execution.RunId, primary, visibility)
		return nil
	}
	start := func(closed bool) (*commonpb.WorkflowExecution, error) {
		run, err := env.start(ctx, waitWorkflow)
		if err != nil {
			return nil, err
		}
		if closed {
			if err := env.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "end"); err != nil {
				return nil, err
			}
			if err := wantResult(ctx, run, "end"); err != nil {
				return nil, err
			}
		}
		execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
		return execution, eventually(ctx, 30*time.Second, func() error { return rows(execution, "1|1", "1") })
	}
	keep, err := start(false)
	if err != nil {
		return err
	}
	target, err := start(true)
	if err != nil {
		return err
	}
	for index, request := range []*historyservice.DeleteWorkflowVisibilityRecordRequest{{Execution: target}, {NamespaceId: ns}} {
		_, err := history.DeleteWorkflowVisibilityRecord(ctx, request)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != []string{"Namespace not set on request.", "WorkflowExecution not set on request."}[index] {
			return fmt.Errorf("visibility validation: %v", err)
		}
	}
	for _, stamp := range []*timestamppb.Timestamp{nil, timestamppb.New(time.Unix(0, 0)), timestamppb.Now()} {
		_, err := history.DeleteWorkflowVisibilityRecord(ctx, &historyservice.DeleteWorkflowVisibilityRecordRequest{NamespaceId: ns, Execution: target, WorkflowCloseTime: stamp, WorkflowStartTime: stamp})
		if err != nil {
			return err
		}
		if err := rows(target, "1|1", "0"); err != nil {
			return err
		}
	}
	if _, err := history.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: target}); err != nil {
		return err
	}
	remove := func(namespace string, execution *commonpb.WorkflowExecution, archetype uint32) error {
		_, err := history.DeleteExecution(ctx, &historyservice.DeleteExecutionRequest{NamespaceId: namespace, Execution: execution, ArchetypeId: archetype, Reason: "eval", Identity: "history-delete"})
		return err
	}
	arch := chasm.WorkflowArchetypeID
	for _, test := range []struct {
		namespace string
		execution *commonpb.WorkflowExecution
		code      codes.Code
		message   string
	}{
		{"", target, codes.InvalidArgument, "Missing namespace UUID."},
		{"invalid", target, codes.InvalidArgument, "Invalid namespace UUID."},
		{ns, nil, codes.InvalidArgument, "Can't load workflow execution.  WorkflowId not set."},
		{ns, &commonpb.WorkflowExecution{WorkflowId: target.WorkflowId, RunId: "bad"}, codes.InvalidArgument, "RunId is not valid UUID."},
		{ns, &commonpb.WorkflowExecution{WorkflowId: target.WorkflowId, RunId: uuid.NewString()}, codes.NotFound, "workflow not found for ID: " + target.WorkflowId},
		{ns, keep, codes.Internal, "workflow root Terminate should not be called"},
	} {
		if err := remove(test.namespace, test.execution, arch); status.Code(err) != test.code || status.Convert(err).Message() != test.message {
			return fmt.Errorf("expected %s %s got %v", test.code, test.message, err)
		}
	}
	if err := rows(keep, "1|1", "1"); err != nil {
		return err
	}
	victim, err := start(true)
	if err != nil {
		return err
	}
	if err := remove(ns, victim, arch); err != nil {
		return err
	}
	if err := eventually(ctx, 75*time.Second, func() error { return rows(victim, "0|0", "0") }); err != nil {
		return err
	}
	if err := remove(ns, victim, arch); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "workflow not found for ID: "+victim.WorkflowId {
		return fmt.Errorf("retry: %v", err)
	}
	if err := rows(target, "1|1", "0"); err != nil {
		return err
	}
	limiter := chasm.GenerateTypeID("flowcontrol.concurrency_limiter")
	if err := ReserveAndCommitSlot(ctx, ns, keep.WorkflowId, uuid.NewString(), nil); err != nil {
		return err
	}
	typedRows := func(archetype uint32, want string) error {
		cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wf="+keep.WorkflowId, "-v", fmt.Sprint("arch=", archetype))
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT (SELECT count(*) FROM current_chasm_executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND business_id=:'wf' AND archetype_id=:arch),(SELECT count(*) FROM executions WHERE namespace_id=decode(replace(:'ns','-',''),'hex') AND workflow_id=:'wf');`)
		out, err := cmd.CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != want {
			return fmt.Errorf("archetype %d and workflow got %q want %s: %v", archetype, out, want, err)
		}
		fmt.Printf("archetype %d and workflow %s\n", archetype, want)
		return nil
	}
	deleteTyped := func(archetype uint32, name string) error {
		if err := typedRows(archetype, "1|2"); err != nil {
			return err
		}
		current := &commonpb.WorkflowExecution{WorkflowId: keep.WorkflowId}
		if err := remove(ns, current, archetype); err != nil {
			return fmt.Errorf("delete %s: %w", name, err)
		}
		if err := eventually(ctx, 45*time.Second, func() error { return typedRows(archetype, "0|1") }); err != nil {
			return err
		}
		if err := remove(ns, current, archetype); status.Code(err) != codes.NotFound || status.Convert(err).Message() != name+" not found for ID: "+keep.WorkflowId {
			return fmt.Errorf("%s retry: %v", name, err)
		}
		return rows(keep, "1|1", "1")
	}
	if err := deleteTyped(limiter, "concurrency_limiter"); err != nil {
		return err
	}
	_, err = schedulerpb.NewSchedulerServiceClient(conn).CreateSentinel(ctx, &schedulerpb.CreateSentinelRequest{NamespaceId: ns, Namespace: env.Namespace, ScheduleId: keep.WorkflowId, RequestId: uuid.NewString()})
	if err != nil {
		return err
	}
	return deleteTyped(chasm.GenerateTypeID("scheduler.scheduler"), "scheduler")
}
