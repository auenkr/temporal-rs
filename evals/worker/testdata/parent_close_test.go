package main

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/rpc"
	pcp "go.temporal.io/server/service/worker/parentclosepolicy"
)

const processor = "temporal-sys-parent-close-policy-workflow"
const processActivity = "temporal-sys-parent-close-policy-activity"

func waitingChild(ctx workflow.Context) error {
	s := workflow.NewSelector(ctx)
	s.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
	s.AddReceive(workflow.GetSignalChannel(ctx, "finish"), func(c workflow.ReceiveChannel, _ bool) { var done bool; c.Receive(ctx, &done) })
	s.Select(ctx)
	return ctx.Err()
}

// Leave all children open so only the explicit processor request can close them.
func leaveChildren(ctx workflow.Context) ([]workflow.Execution, error) {
	var children []workflow.Execution
	for _, suffix := range []string{"terminate", "cancel", "abandon"} {
		opts := workflow.ChildWorkflowOptions{WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID + "-" + suffix, ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON}
		future := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opts), waitingChild)
		var child workflow.Execution
		if err := future.GetChildWorkflowExecution().Get(ctx, &child); err != nil {
			return nil, err
		}
		children = append(children, child)
	}
	return children, nil
}

func TestParentCloseHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	settings, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER")}, Impl: impl, Env: settings, LogDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Kill()
	env, err := scenarios.Setup(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	defer env.Close()
	cli := env.Client
	ns, err := cli.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := rpc.Dial("127.0.0.1:7234", nil, log.NewNoopLogger(), metrics.NoopMetricsHandler)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const childrenQueue = "eval-child-workflows"
	app := worker.New(cli, childrenQueue, worker.Options{})
	app.RegisterWorkflow(leaveChildren)
	app.RegisterWorkflow(waitingChild)
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()
	for _, first := range []string{"go", "rust"} {
		second := "rust"
		if first == "rust" {
			second = "go"
		}
		t.Run(first+"-to-"+second, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			queue := "eval-parent-close-" + first
			start := func(lang, mode string) func() {
				if lang == "go" {
					w := worker.New(cli, queue, worker.Options{Identity: "go-parent-close", LocalActivityWorkerOnly: mode != "full"})
					w.RegisterWorkflowWithOptions(pcp.ProcessorWorkflow, workflow.RegisterOptions{Name: processor})
					if mode == "full" {
						w.RegisterActivityWithOptions(pcp.EvalActivity(historyservice.NewHistoryServiceClient(conn)), activity.RegisterOptions{Name: processActivity})
					}
					if err := w.Start(); err != nil {
						t.Fatal(err)
					}
					return w.Stop
				}
				cmd := exec.CommandContext(ctx, os.Getenv("PARENT_CLOSE_WORKER"))
				cmd.Env = append(os.Environ(), "TEMPORAL_NAMESPACE="+env.Namespace, "TASK_QUEUE="+queue, "PARENT_CLOSE_MODE="+mode)
				cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				return func() {
					if err := cmd.Process.Signal(os.Interrupt); err != nil {
						t.Error(err)
					}
					if err := cmd.Wait(); err != nil {
						t.Error(err)
					}
				}
			}
			parent, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue + "-parent", TaskQueue: childrenQueue}, leaveChildren)
			if err != nil {
				t.Fatal(err)
			}
			var children []workflow.Execution
			if err := parent.Get(ctx, &children); err != nil {
				t.Fatal(err)
			}
			if len(children) != 3 {
				t.Fatal(children)
			}
			batch := pcp.Request{ParentExecution: &commonpb.WorkflowExecution{WorkflowId: parent.GetID(), RunId: parent.GetRunID()}}
			policies := []enumspb.ParentClosePolicy{enumspb.PARENT_CLOSE_POLICY_TERMINATE, enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL, enumspb.PARENT_CLOSE_POLICY_ABANDON}
			for i, ch := range children {
				batch.Executions = append(batch.Executions, pcp.RequestDetail{Namespace: env.Namespace, NamespaceID: ns.NamespaceInfo.Id, WorkflowID: ch.ID, RunID: ch.RunID, Policy: policies[i]})
			}
			// A missing execution must not prevent processing the rest of the batch.
			missing := batch.Executions[0]
			missing.WorkflowID += "-missing"
			batch.Executions = append([]pcp.RequestDetail{missing}, batch.Executions...)
			legacy, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue + "-legacy", TaskQueue: childrenQueue}, waitingChild)
			if err != nil {
				t.Fatal(err)
			}
			legacyBatch := pcp.Request{Executions: []pcp.RequestDetail{{Namespace: env.Namespace, NamespaceID: ns.NamespaceInfo.Id, WorkflowID: legacy.GetID(), RunID: legacy.GetRunID(), Policy: enumspb.PARENT_CLOSE_POLICY_TERMINATE}}}
			stop := start(first, "workflow")
			defer func() { stop() }()
			run, err := cli.SignalWithStartWorkflow(ctx, queue, "ParentClosePolicyProcessorChannelName", batch, client.StartWorkflowOptions{TaskQueue: queue}, processor)
			if err != nil {
				t.Fatal(err)
			}
			it := cli.GetWorkflowHistory(ctx, queue, run.GetRunID(), true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var owners []string
			var completed int
			var scheduled int
			for it.HasNext() {
				event, err := it.Next()
				if err != nil {
					t.Fatal(err)
				}
				if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil {
					owners = append(owners, a.Identity)
				}
				if a := event.GetActivityTaskScheduledEventAttributes(); a != nil {
					if a.ActivityType.Name != processActivity || a.ScheduleToStartTimeout.AsDuration() != time.Minute || a.StartToCloseTimeout.AsDuration() != 5*time.Minute || a.RetryPolicy.GetBackoffCoefficient() != 1.7 {
						t.Fatalf("activity options %v", a)
					}
					scheduled++
					if scheduled != 1 {
						continue
					}
					stop()
					stop = func() {}
					// Queue a legacy request without parent IDs during the gap between workers.
					if err := cli.SignalWorkflow(ctx, queue, run.GetRunID(), "ParentClosePolicyProcessorChannelName", legacyBatch); err != nil {
						t.Fatal(err)
					}
					stop = start(second, "full")
				}
				if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
					if a.Identity != second+"-parent-close" {
						t.Fatalf("activity owner %q", a.Identity)
					}
					completed++
				}
			}
			if err := run.Get(ctx, nil); err != nil {
				t.Fatal(err)
			}
			if scheduled != 2 || completed != 2 || len(owners) < 2 || owners[0] != first+"-parent-close" || owners[len(owners)-1] != second+"-parent-close" {
				t.Fatalf("owners %v completed %d", owners, completed)
			}
			closeEvents := cli.GetWorkflowHistory(ctx, legacy.GetID(), legacy.GetRunID(), true, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
			if !closeEvents.HasNext() {
				t.Fatal("legacy request missing close event")
			}
			closed, err := closeEvents.Next()
			if err != nil || closed.GetWorkflowExecutionTerminatedEventAttributes().GetIdentity() != processor {
				t.Fatalf("legacy close %v error %v", closed, err)
			}
			if err := cli.SignalWorkflow(ctx, children[2].ID, children[2].RunID, "finish", true); err != nil {
				t.Fatal(err)
			}
			ends := []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED}
			for i, ch := range children {
				events := cli.GetWorkflowHistory(ctx, ch.ID, ch.RunID, true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var end enumspb.EventType
				var requested bool
				for events.HasNext() {
					e, err := events.Next()
					if err != nil {
						t.Fatal(err)
					}
					end = e.EventType
					if a := e.GetWorkflowExecutionTerminatedEventAttributes(); a != nil && (a.Identity != processor || a.Reason != "by parent close policy") {
						t.Fatalf("termination %v", a)
					}
					if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
						requested = a.Identity == processor
					}
				}
				if end != ends[i] || requested != (i == 1) {
					t.Fatalf("policy %v end %v cancel %v", policies[i], end, requested)
				}
				t.Logf("%v -> %v via %v", policies[i], end, owners)
			}
		})
	}
}
