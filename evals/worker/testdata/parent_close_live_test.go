// Overlaid into the eval command. Both namespaces, both History hosts, and the
// destination's global Worker are real. Only the source processor is isolated.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/rpc"
	pcp "go.temporal.io/server/service/worker/parentclosepolicy"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestParentCloseLive(t *testing.T) {
	t.Chdir("../..")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	if err := os.MkdirAll(filepath.Join(os.Getenv("RESULTS"), "namespace-logs"), 0755); err != nil {
		t.Fatal(err)
	}
	active, standby := &restoreCluster{name: "active"}, &restoreCluster{name: "standby"}
	defer func() {
		if err := errors.Join(standby.close(), active.close()); err != nil {
			t.Error(err)
		}
	}()
	if err := active.start(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if err := standby.start(ctx, 1000); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]*restoreCluster{{active, standby}, {standby, active}} {
		if _, err := pair[0].operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{FrontendAddress: pair[1].address, EnableRemoteClusterConnection: true, EnableReplication: true}); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []*restoreCluster{active, standby} {
		if err := awaitRestore(ctx, c.name+" discovered peer", func(ctx context.Context) error {
			r, err := c.operator.ListClusters(ctx, &op.ListClustersRequest{})
			if err != nil {
				return err
			}
			if len(r.Clusters) != 2 {
				return fmt.Errorf("clusters %v", r)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	global, local := "evals-orders-"+uuid.NewString(), "evals-source-"+uuid.NewString()
	if err := awaitRestore(ctx, "registered global namespace", func(ctx context.Context) error {
		_, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: global, IsGlobalNamespace: true, ActiveClusterName: active.name, Clusters: []*replicationpb.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}}, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := standby.waitState(ctx, global, enumspb.NAMESPACE_STATE_REGISTERED, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := standby.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: local, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	ns, err := standby.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: global})
	if err != nil {
		t.Fatal(err)
	}
	historyConn, err := rpc.Dial("127.0.0.1:8234", nil, log.NewNoopLogger(), metrics.NoopMetricsHandler)
	if err != nil {
		t.Fatal(err)
	}
	defer historyConn.Close()
	history := historyservice.NewHistoryServiceClient(historyConn)
	// Go checks the active namespace before looking up an execution. A missing run
	// on the standby must never cause a silent drop by the processor.
	if err := awaitRestore(ctx, "standby returned active cluster before run lookup", func(ctx context.Context) error {
		_, err := history.TerminateWorkflowExecution(ctx, &historyservice.TerminateWorkflowExecutionRequest{NamespaceId: ns.NamespaceInfo.Id, TerminateRequest: &wf.TerminateWorkflowExecutionRequest{Namespace: global, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "never-started"}}})
		var inactive *serviceerror.NamespaceNotActive
		if !errors.As(err, &inactive) || inactive.ActiveCluster != active.name || inactive.CurrentCluster != standby.name {
			return fmt.Errorf("termination returned %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	source, err := client.DialContext(ctx, client.Options{HostPort: standby.address, Namespace: local})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	app, err := client.DialContext(ctx, client.Options{HostPort: active.address, Namespace: global})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	const appQueue = "eval-parent-close-orders"
	w := worker.New(app, appQueue, worker.Options{})
	w.RegisterWorkflow(leaveChildren)
	w.RegisterWorkflow(waitingChild)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	// A replacement Frontend must survive the subtest which restarted it.
	clusterCtx := ctx
	for _, lang := range []string{"go", "rust"} {
		if !t.Run(lang, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(ctx, 150*time.Second)
			defer cancel()
			queue := "eval-parent-close-live-" + lang
			if lang == "go" {
				workerGo := worker.New(source, queue, worker.Options{Identity: "go-parent-close"})
				workerGo.RegisterWorkflowWithOptions(pcp.ProcessorWorkflow, workflow.RegisterOptions{Name: processor})
				workerGo.RegisterActivityWithOptions(pcp.EvalLiveActivity(history, active.conn), activity.RegisterOptions{Name: processActivity})
				if err := workerGo.Start(); err != nil {
					t.Fatal(err)
				}
				defer workerGo.Stop()
			} else {
				cmd := exec.CommandContext(ctx, os.Getenv("PARENT_CLOSE_WORKER"))
				cmd.Env = append(os.Environ(), "TEMPORAL_NAMESPACE="+local, "TASK_QUEUE="+queue, "PARENT_CLOSE_MODE=two-cluster")
				cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				defer func() {
					_ = cmd.Process.Signal(os.Interrupt)
					if err := cmd.Wait(); err != nil {
						t.Error(err)
					}
				}()
			}
			parent, err := app.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue + "-parent", TaskQueue: appQueue}, leaveChildren)
			if err != nil {
				t.Fatal(err)
			}
			var children []workflow.Execution
			if err := parent.Get(ctx, &children); err != nil || len(children) != 3 {
				t.Fatalf("children %v error %v", children, err)
			}
			batch := pcp.Request{ParentExecution: &commonpb.WorkflowExecution{WorkflowId: parent.GetID(), RunId: parent.GetRunID()}}
			policies := []enumspb.ParentClosePolicy{enumspb.PARENT_CLOSE_POLICY_TERMINATE, enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL, enumspb.PARENT_CLOSE_POLICY_ABANDON}
			for i, ch := range children {
				batch.Executions = append(batch.Executions, pcp.RequestDetail{Namespace: global, NamespaceID: ns.NamespaceInfo.Id, WorkflowID: ch.ID, RunID: ch.RunID, Policy: policies[i]})
			}
			// Stop the real destination before the first attempt and keep the
			// source running. Require a recorded delivery failure before recovery.
			if err := stopRestoreServer(active.frontend); err != nil {
				t.Fatal(err)
			}
			active.frontend = nil
			run, err := source.SignalWithStartWorkflow(ctx, queue, "ParentClosePolicyProcessorChannelName", batch, client.StartWorkflowOptions{TaskQueue: queue}, processor)
			if err != nil {
				t.Fatal(err)
			}
			if err := awaitRestore(ctx, "delivery failed while active frontend stopped", func(ctx context.Context) error {
				r, err := source.DescribeWorkflowExecution(ctx, queue, run.GetRunID())
				if err != nil {
					return err
				}
				for _, a := range r.PendingActivities {
					if a.LastFailure != nil {
						msg := strings.ToLower(a.LastFailure.Message)
						if !strings.Contains(msg, "connect") && !strings.Contains(msg, "unavailable") && !strings.Contains(msg, "deadline") && !strings.Contains(msg, "transport") {
							t.Fatalf("unexpected failure while Frontend was down: %v", a.LastFailure)
						}
						t.Logf("outage failure %s", a.LastFailure.Message)
						return nil
					}
				}
				return fmt.Errorf("awaiting failed attempt %v", r.PendingActivities)
			}); err != nil {
				t.Fatal(err)
			}
			if err := active.swap(clusterCtx, os.Getenv("GO_SERVER"), "restored-"+lang); err != nil {
				t.Fatal(err)
			}
			if err := run.Get(ctx, nil); err != nil {
				t.Fatal(err)
			}
			direct := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
			src, err := fullLocalHistory(direct, standby.workflow, local, &commonpb.WorkflowExecution{WorkflowId: queue, RunId: run.GetRunID()})
			if err != nil {
				t.Fatal(err)
			}
			var attempt int32
			var completed int
			for _, e := range src.Events {
				if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
					attempt = a.Attempt
				}
				if a := e.GetActivityTaskCompletedEventAttributes(); a != nil && a.Identity == lang+"-parent-close" {
					completed++
				}
			}
			if attempt < 2 || completed != 1 {
				t.Fatalf("source attempt %d completed %d", attempt, completed)
			}
			if err := awaitRestore(direct, "destination processed the original batch", func(ctx context.Context) error {
				h, err := fullLocalHistory(ctx, active.workflow, "temporal-system", &commonpb.WorkflowExecution{WorkflowId: "parent-close-policy-workflow-0"})
				if err != nil {
					return err
				}
				signals, activities := 0, 0
				for _, e := range h.Events {
					if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
						var got pcp.Request
						if err := converter.GetDefaultDataConverter().FromPayloads(a.Input, &got); err != nil {
							return err
						}
						if got.ParentExecution.GetRunId() != parent.GetRunID() {
							continue
						}
						if a.Identity != "standby-worker-service" || a.SignalName != "ParentClosePolicyProcessorChannelName" || got.ParentExecution.GetWorkflowId() != parent.GetID() || !reflect.DeepEqual(got.Executions, batch.Executions[:2]) {
							return fmt.Errorf("unexpected forwarded signal %v %+v", a, got)
						}
						signals++
					}
					if e.GetActivityTaskCompletedEventAttributes() != nil {
						activities++
					}
				}
				if signals != 1 || activities != 1 || h.Events[len(h.Events)-1].EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
					return fmt.Errorf("remote signals %d activities %d", signals, activities)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := app.SignalWorkflow(ctx, children[2].ID, children[2].RunID, "finish", true); err != nil {
				t.Fatal(err)
			}
			for i, ch := range children {
				it := app.GetWorkflowHistory(ctx, ch.ID, ch.RunID, true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var end enumspb.EventType
				var identity string
				for it.HasNext() {
					e, err := it.Next()
					if err != nil {
						t.Fatal(err)
					}
					end = e.EventType
					if a := e.GetWorkflowExecutionTerminatedEventAttributes(); a != nil {
						identity = a.Identity
						if a.Reason != "by parent close policy" {
							t.Fatal(a)
						}
					}
					if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
						identity = a.Identity
					}
				}
				want := []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED}[i]
				if end != want || (i < 2 && identity != processor) || (i == 2 && identity != "") {
					t.Fatalf("policy %v close %v identity %q", policies[i], end, identity)
				}
				t.Logf("source %s attempt %d, destination %s -> %s", lang, attempt, policies[i], end)
			}
		}) {
			return
		}
	}
}
