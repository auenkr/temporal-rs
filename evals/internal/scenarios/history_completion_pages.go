package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	cmd "go.temporal.io/api/command/v1"
	enums "go.temporal.io/api/enums/v1"
	details "go.temporal.io/api/errordetails/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	h "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryCompletionPages(name string) Scenario {
	return Scenario{Name: name, Once: true, Run: historyCompletionPages}
}

func historyCompletionPages(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	if os.Getenv("EVALS_SCENARIO") != "history_completion_replace" {
		return completionPageRound(ctx, env, "", "")
	}
	owner := os.Getenv("HISTORY_IMPL")
	if !((owner == cluster.Go && os.Getenv("DBNAME") == "temporal_baseline") || (owner == cluster.Rust && os.Getenv("DBNAME") == "temporal_rust_history")) {
		return fmt.Errorf("requires isolated paired History databases")
	}
	targets := []string{owner}
	if owner == cluster.Rust {
		targets = append(targets, cluster.Go, cluster.Rust)
	}
	for _, next := range targets {
		if err := completionPageRound(ctx, env, owner, next); err != nil {
			return fmt.Errorf("completion pages %s->%s: %w", owner, next, err)
		}
		owner = next
	}
	return nil
}

func completionPageRound(ctx context.Context, env *Env, from, to string) error {
	description, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := description.GetNamespaceInfo().GetId()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := h.NewHistoryServiceClient(conn)
	id := uuid.NewString()
	queue := "pages-" + id
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: queue, WorkflowTaskTimeout: time.Minute, WorkflowRunTimeout: 5 * time.Minute,
	}, waitWorkflow)
	if err != nil {
		return err
	}
	task, err := env.pollWorkflow(ctx, queue)
	if err != nil {
		return err
	}
	start, err := readRepair(ctx, ns, run)
	if err != nil || start.next != 4 || start.info.WorkflowTaskStartedEventId != 3 || task.GetAttempt() != 1 || task.GetWorkflowExecution().GetRunId() != run.GetRunID() {
		return fmt.Errorf("expected persisted initial task: %v", err)
	}
	marker := func(label string) *cmd.Command {
		return &cmd.Command{CommandType: enums.COMMAND_TYPE_RECORD_MARKER, Attributes: &cmd.Command_RecordMarkerCommandAttributes{RecordMarkerCommandAttributes: &cmd.RecordMarkerCommandAttributes{MarkerName: label}}}
	}
	complete := &cmd.Command{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{}}}
	send := func(page int32, intermediate bool, code codes.Code, message string, commands ...*cmd.Command) error {
		reply, err := history.RespondWorkflowTaskCompleted(ctx, &h.RespondWorkflowTaskCompletedRequest{
			NamespaceId: ns, CompleteRequest: &wf.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: "pages", PageNumber: page, IntermediatePage: intermediate, Commands: commands,
			},
		})
		if status.Code(err) != code || (message != "" && status.Convert(err).Message() != message) {
			return fmt.Errorf("page %d intermediate=%t want %s %q got %v", page, intermediate, code, message, err)
		}
		if code == codes.Aborted {
			d := status.Convert(err).Details()
			if len(d) != 1 {
				return fmt.Errorf("buffer loss details %v", d)
			}
			if _, ok := d[0].(*details.WorkflowTaskCompletionBufferLostFailure); !ok {
				return fmt.Errorf("unexpected detail %T", d[0])
			}
		}
		if intermediate && code == codes.OK && !proto.Equal(reply, &h.RespondWorkflowTaskCompletedResponse{}) {
			return fmt.Errorf("intermediate response %v", reply)
		}
		if intermediate || code != codes.OK {
			row, err := readRepair(ctx, ns, run)
			if err != nil || row.next != start.next || row.version != start.version || !proto.Equal(row.info, start.info) {
				return fmt.Errorf("page %d changed persisted execution: %v", page, err)
			}
		}
		return nil
	}
	var labels []string
	if to != "" {
		pages := []string{"first", "second"}
		buffer := func() error {
			for i, label := range pages {
				if err := send(int32(i), true, codes.OK, "", marker(label)); err != nil {
					return err
				}
			}
			return nil
		}
		if err := buffer(); err != nil {
			return err
		}
		before := env.Cluster.PIDs()
		if err := env.Cluster.SwapHistory(ctx, to); err != nil {
			return err
		}
		after := env.Cluster.PIDs()
		if before["history"] <= 0 || after["history"] <= 0 || before["history"] == after["history"] {
			return fmt.Errorf("History was not replaced: %v -> %v", before, after)
		}
		for _, role := range []string{"frontend", "matching", "worker"} {
			if before[role] <= 0 || before[role] != after[role] {
				return fmt.Errorf("%s changed during History replacement", role)
			}
		}
		replacement, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer replacement.Close()
		history = h.NewHistoryServiceClient(replacement)
		final := func(code codes.Code, message string) error {
			return send(2, false, code, message, marker("final"), complete)
		}
		if err := final(codes.Aborted, "workflow task completion buffer lost for scheduled event 2 attempt 1"); err != nil {
			return err
		}
		if err := buffer(); err != nil {
			return err
		}
		if err := send(0, true, codes.OK, "", marker("duplicate")); err != nil {
			return err
		}
		if err := final(codes.OK, ""); err != nil {
			return err
		}
		closed, err := readRepair(ctx, ns, run)
		if err != nil || closed.version != start.version+1 || closed.next != 9 {
			return fmt.Errorf("expected a single completion write: before=%d after=%d next=%d: %v", start.version, closed.version, closed.next, err)
		}
		// The rejected replay must leave the closed state unchanged.
		start = closed
		if err := final(codes.NotFound, "Workflow task not found."); err != nil {
			return err
		}
		labels = append(pages, "final")
	} else if os.Getenv("EVALS_SCENARIO") == "history_completion_disabled" {
		msg := "workflow task completion pagination is disabled for this namespace " + env.Namespace
		if err := send(0, true, codes.FailedPrecondition, msg, marker("disabled")); err != nil {
			return err
		}
		if err := send(1, false, codes.FailedPrecondition, msg, complete); err != nil {
			return err
		}
		if err := send(0, false, codes.OK, "", complete); err != nil {
			return err
		}
	} else {
		lost := "workflow task completion buffer lost for scheduled event 2 attempt 1"
		limit := "workflow task completion pagination supports at most 1024 pages"
		for _, probe := range []struct {
			page    int32
			more    bool
			code    codes.Code
			message string
			command *cmd.Command
		}{
			{1, false, codes.Aborted, lost, complete},
			{-1, true, codes.InvalidArgument, "workflow task completion pagination page number must be non-negative", marker("negative")},
			{1024, true, codes.InvalidArgument, limit, marker("oversized")},
			{0, true, codes.Aborted, "workflow task completion buffer memory limit for new paginations reached", marker(strings.Repeat("a", 400))},
			{0, true, codes.OK, "", marker(strings.Repeat("b", 300))},
			{1, true, codes.Aborted, "workflow task completion buffer memory limit reached while buffering page 1", marker(strings.Repeat("c", 220))},
			{1, false, codes.Aborted, lost, complete},
			{0, true, codes.OK, "", marker("discard")},
			{1, true, codes.InvalidArgument, "intermediate workflow task page must carry at least one command", nil},
			{1, false, codes.Aborted, lost, complete},
			{0, true, codes.OK, "", marker("gap")},
			{2, false, codes.Aborted, "workflow task completion buffer missing page 1 of 2", complete},
			{1, false, codes.Aborted, lost, complete},
			{1, true, codes.OK, "", marker("second")},
			{1, true, codes.OK, "", marker("duplicate")},
			{0, true, codes.OK, "", marker("first")},
			{1024, false, codes.InvalidArgument, limit, complete},
		} {
			var commands []*cmd.Command
			if probe.command != nil {
				commands = append(commands, probe.command)
			}
			if err := send(probe.page, probe.more, probe.code, probe.message, commands...); err != nil {
				return err
			}
		}
		labels = []string{"first", "second", "final"}
		if err := send(2, false, codes.OK, "", marker("final"), complete); err != nil {
			return err
		}
	}
	events, err := (resetWorkflow{env: env, id: id}).history(ctx, run.GetRunID())
	if err != nil || len(events) != 5+len(labels) || events[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 || events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 4 {
		return fmt.Errorf("unexpected completion history %v: %v", events, err)
	}
	for i, label := range labels {
		m := events[4+i].GetMarkerRecordedEventAttributes()
		if m.GetMarkerName() != label || m.GetWorkflowTaskCompletedEventId() != 4 {
			return fmt.Errorf("marker %d want %s got %v", i, label, m)
		}
	}
	fmt.Printf("completion pages markers=%v events=%d\n", labels, len(events))
	if to != "" {
		if events[3].GetWorkflowTaskCompletedEventAttributes().GetScheduledEventId() != 2 {
			return fmt.Errorf("wrong scheduled task")
		}
		fmt.Printf("completion replacement=%s->%s lost=Aborted attempt=1 writes=1 markers=3 replay=NotFound\n", from, to)
		return nil
	}
	if len(labels) != 0 {
		// The terminal command can be on an intermediate page, followed by
		// a commandless final request. The task has to stay started until then.
		id = uuid.NewString()
		queue = "empty-final-" + id
		run, err = env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: id, TaskQueue: queue, WorkflowTaskTimeout: time.Minute, WorkflowRunTimeout: 5 * time.Minute,
		}, waitWorkflow)
		if err != nil {
			return err
		}
		task, err = env.pollWorkflow(ctx, queue)
		if err != nil || task.GetWorkflowExecution().GetRunId() != run.GetRunID() {
			return fmt.Errorf("empty final task: %v", err)
		}
		start, err = readRepair(ctx, ns, run)
		if err != nil || start.next != 4 {
			return fmt.Errorf("empty final initial state: %v", err)
		}
		if err := send(0, true, codes.OK, "", complete); err != nil {
			return err
		}
		if err := send(1, false, codes.OK, ""); err != nil {
			return err
		}
		closed, err := (resetWorkflow{env: env, id: id}).history(ctx, run.GetRunID())
		if err != nil || len(closed) != 5 || closed[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 || closed[4].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 4 {
			return fmt.Errorf("commandless final history: %v %v", closed, err)
		}

		// A task-local overflow consumes the attempt and terminates the workflow.
		// Use another run so the previous success remains independently observable.
		id = uuid.NewString()
		queue = "oversize-" + id
		run, err = env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: id, TaskQueue: queue, WorkflowTaskTimeout: time.Minute, WorkflowRunTimeout: 5 * time.Minute,
		}, waitWorkflow)
		if err != nil {
			return err
		}
		task, err = env.pollWorkflow(ctx, queue)
		if err != nil || task.GetWorkflowExecution().GetRunId() != run.GetRunID() {
			return fmt.Errorf("overflow task: %v", err)
		}
		_, err = history.RespondWorkflowTaskCompleted(ctx, &h.RespondWorkflowTaskCompletedRequest{
			NamespaceId: ns, CompleteRequest: &wf.RespondWorkflowTaskCompletedRequest{
				Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: "pages", IntermediatePage: true,
				Commands: []*cmd.Command{marker(strings.Repeat("x", 1050))},
			},
		})
		want := "RequestTooLarge: workflow task completion buffer size exceeds the per-workflow limit"
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != want {
			return fmt.Errorf("overflow response: %v", err)
		}
		terminal, err := (resetWorkflow{env: env, id: id}).history(ctx, run.GetRunID())
		if err != nil || len(terminal) != 5 || terminal[3].GetWorkflowTaskFailedEventAttributes().GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_REQUEST_TOO_LARGE || terminal[4].GetWorkflowExecutionTerminatedEventAttributes().GetReason() != want {
			return fmt.Errorf("overflow history: %v %v", terminal, err)
		}
	}
	return nil
}
