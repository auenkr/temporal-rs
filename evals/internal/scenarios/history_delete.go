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
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var HistoryDelete = Scenario{Name: "history_delete", Once: true, Run: historyDelete}

func historyDelete(ctx context.Context, env *Env) error {
	return historyDeleteProbe(ctx, env, false)
}

func historyDeleteProbe(ctx context.Context, env *Env, direct bool) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	description, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := description.NamespaceInfo.Id
	if !direct {
		ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	}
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
	var keep *commonpb.WorkflowExecution
	if !direct {
		keep, err = start(false)
		if err != nil {
			return err
		}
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
	if direct {
		victim, err := start(true)
		if err != nil {
			return err
		}
		if err := remove("", victim, arch); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Missing namespace UUID." {
			return fmt.Errorf("delete validation: %v", err)
		}
		if err := rows(victim, "1|1", "1"); err != nil {
			return err
		}
		if err := remove(ns, victim, arch); err != nil {
			return err
		}
		if err := eventually(ctx, 75*time.Second, func() error { return rows(victim, "0|0", "0") }); err != nil {
			return err
		}
		if err := rows(target, "1|1", "0"); err != nil {
			return err
		}
		response, err := history.ForceDeleteWorkflowExecution(ctx, &historyservice.ForceDeleteWorkflowExecutionRequest{NamespaceId: ns, Request: &adminservice.DeleteWorkflowExecutionRequest{Execution: target}})
		if err != nil || response.GetResponse() == nil || len(response.Response.Warnings) != 0 {
			return fmt.Errorf("force closed execution: %v %v", response, err)
		}
		return rows(target, "0|0", "0")
	}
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
	if err := deleteTyped(chasm.GenerateTypeID("scheduler.scheduler"), "scheduler"); err != nil {
		return err
	}
	force := func(execution *commonpb.WorkflowExecution, archetype uint32, warning string) error {
		response, err := history.ForceDeleteWorkflowExecution(ctx, &historyservice.ForceDeleteWorkflowExecutionRequest{NamespaceId: ns, ArchetypeId: archetype, Request: &adminservice.DeleteWorkflowExecutionRequest{Execution: execution}})
		if err != nil {
			return err
		}
		if response.Response == nil || (warning == "" && len(response.Response.Warnings) != 0) || (warning != "" && (len(response.Response.Warnings) != 1 || response.Response.Warnings[0] != warning)) {
			return fmt.Errorf("force delete: got %v want warning %q", response, warning)
		}
		fmt.Printf("force delete %s warning=%q\n", execution, warning)
		return nil
	}
	branches := make(map[string]string)
	branch := func(execution *commonpb.WorkflowExecution, present bool) error {
		if present {
			state, err := history.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
			if err != nil {
				return err
			}
			var token persistencespb.HistoryBranch
			if err := proto.Unmarshal(state.CurrentBranchToken, &token); err != nil || token.TreeId != execution.RunId || token.BranchId == "" {
				return fmt.Errorf("bad branch token %v: %v", &token, err)
			}
			branches[execution.RunId] = token.BranchId
		}
		cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", os.Getenv("DBNAME"), "-v", "run="+execution.RunId, "-v", "branch="+branches[execution.RunId])
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT EXISTS(SELECT FROM history_tree WHERE tree_id=decode(replace(:'run','-',''),'hex') AND branch_id=decode(replace(:'branch','-',''),'hex')),EXISTS(SELECT FROM history_node WHERE tree_id=decode(replace(:'run','-',''),'hex') AND branch_id=decode(replace(:'branch','-',''),'hex')),(SELECT count(*) FROM history_tree WHERE tree_id=decode(replace(:'run','-',''),'hex')),EXISTS(SELECT FROM history_node WHERE tree_id=decode(replace(:'run','-',''),'hex'));`)
		out, err := cmd.CombinedOutput()
		want := "f|f|0|f"
		if present {
			want = "t|t|1|t"
		}
		if err != nil || strings.TrimSpace(string(out)) != want {
			return fmt.Errorf("history %s got %q want %s: %v", execution, out, want, err)
		}
		fmt.Printf("history tree and nodes %s branch=%s presence and total=%s", execution.RunId, branches[execution.RunId], out)
		return nil
	}
	old, err := start(true)
	if err != nil {
		return err
	}
	successor, err := env.startID(ctx, old.WorkflowId, waitWorkflow)
	if err != nil {
		return err
	}
	active := &commonpb.WorkflowExecution{WorkflowId: old.WorkflowId, RunId: successor.GetRunID()}
	if err := eventually(ctx, 30*time.Second, func() error { return rows(active, "1|1", "1") }); err != nil {
		return err
	}
	if err := rows(old, "1|0", "1"); err != nil {
		return err
	}
	current := &commonpb.WorkflowExecution{WorkflowId: old.WorkflowId}
	for _, execution := range []*commonpb.WorkflowExecution{old, active} {
		if err := branch(execution, true); err != nil {
			return err
		}
		read := &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution}
		if _, err := history.GetMutableState(ctx, read); err != nil {
			return err
		}
		selected := execution
		if execution == active {
			selected = current
		}
		if err := force(selected, 0, ""); err != nil {
			return err
		}
		if err := rows(execution, "0|0", "0"); err != nil {
			return err
		}
		if err := branch(execution, false); err != nil {
			return err
		}
		if _, err := history.GetMutableState(ctx, read); status.Code(err) != codes.NotFound {
			return fmt.Errorf("cached after force delete: %v", err)
		}
		warning := fmt.Sprintf("Unable to load mutable state. Skipping workflow history deletion.. Error: workflow execution not found for workflow ID %q and run ID %q", execution.WorkflowId, execution.RunId)
		if err := force(execution, arch, warning); err != nil {
			return err
		}
		if execution == old {
			if err := rows(active, "1|1", "1"); err != nil {
				return err
			}
		}
	}
	if err := force(current, 0, ""); status.Code(err) != codes.NotFound {
		return fmt.Errorf("current retry: %v", err)
	}
	if err := ReserveAndCommitSlot(ctx, ns, keep.WorkflowId, uuid.NewString(), nil); err != nil {
		return err
	}
	if err := typedRows(limiter, "1|2"); err != nil {
		return err
	}
	typed := &commonpb.WorkflowExecution{WorkflowId: keep.WorkflowId}
	if err := force(typed, limiter, ""); err != nil {
		return err
	}
	if err := typedRows(limiter, "0|1"); err != nil {
		return err
	}
	if err := force(typed, limiter, ""); status.Code(err) != codes.NotFound {
		return fmt.Errorf("limiter retry: %v", err)
	}
	if _, err := history.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: keep}); err != nil {
		return err
	}
	if err := branch(keep, true); err != nil {
		return err
	}
	return rows(keep, "1|1", "1")
}
