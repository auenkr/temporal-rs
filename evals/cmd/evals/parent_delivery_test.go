package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func deliveryChild(ctx workflow.Context) (string, error) {
	info := workflow.GetInfo(ctx)
	parent := info.ParentWorkflowExecution
	if err := workflow.SignalExternalWorkflow(ctx, parent.ID, parent.RunID, "ready", info.WorkflowExecution.RunID).Get(ctx, nil); err != nil {
		return "", err
	}
	var result string
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) {})
	sel.AddReceive(workflow.GetSignalChannel(ctx, "release"), func(ch workflow.ReceiveChannel, _ bool) {
		ch.Receive(ctx, &result)
	})
	sel.Select(ctx)
	return result, ctx.Err()
}

func deliveryParent(ctx workflow.Context) (map[string]string, error) {
	ids := map[string]string{}
	for i := range 11 {
		id := fmt.Sprintf("abandon-%d", i)
		policy := enum.PARENT_CLOSE_POLICY_ABANDON
		switch i {
		case 0:
			id, policy = "policy-default", enum.PARENT_CLOSE_POLICY_UNSPECIFIED
		case 1:
			id, policy = "policy-terminate", enum.PARENT_CLOSE_POLICY_TERMINATE
		case 2:
			id, policy = "policy-cancel", enum.PARENT_CLOSE_POLICY_REQUEST_CANCEL
		}
		child := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: id, ParentClosePolicy: policy}), deliveryChild)
		var ex workflow.Execution
		if err := child.GetChildWorkflowExecution().Get(ctx, &ex); err != nil {
			return nil, err
		}
		var ready string
		workflow.GetSignalChannel(ctx, "ready").Receive(ctx, &ready)
		if ex.ID != id || ready == "" || ready != ex.RunID {
			return nil, fmt.Errorf("unexpected child %v", ex)
		}
		ids[id] = ready
	}
	return ids, nil
}

func checkDeliveryPayload(input *common.Payloads, ids map[string]string, name, ns string) error {
	var batch struct {
		ParentExecution *common.WorkflowExecution
		Executions      []struct {
			Namespace, NamespaceID, WorkflowID, RunID string
			Policy                                    enum.ParentClosePolicy
		}
	}
	if len(input.GetPayloads()) != 1 || json.Unmarshal(input.Payloads[0].Data, &batch) != nil ||
		batch.ParentExecution.GetWorkflowId() != "policy-parent" || batch.ParentExecution.GetRunId() != ids["policy-parent"] || len(batch.Executions) != 3 {
		return fmt.Errorf("unexpected parent or batch size %v", input)
	}
	want := map[string]enum.ParentClosePolicy{
		"policy-default":   enum.PARENT_CLOSE_POLICY_TERMINATE,
		"policy-terminate": enum.PARENT_CLOSE_POLICY_TERMINATE,
		"policy-cancel":    enum.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
	}
	for _, child := range batch.Executions {
		policy, ok := want[child.WorkflowID]
		if !ok || child.Policy != policy || child.RunID != ids[child.WorkflowID] || child.Namespace != name || child.NamespaceID != ns {
			return fmt.Errorf("unexpected processor target %+v", child)
		}
		delete(want, child.WorkflowID)
	}
	return nil
}

func TestUnrelayedParent(t *testing.T) {
	kind := os.Getenv("PARENT_DELIVERY")
	if kind == "" {
		t.Skip("isolated system processor")
	}
	require.Contains(t, []string{cluster.Go, cluster.Rust}, kind)
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "5432", os.Getenv("SQL_PORT"))
	require.Equal(t, "temporal_unrelayed_"+kind, os.Getenv("DBNAME"))
	require.Equal(t, "temporal_visibility_unrelayed_"+kind, os.Getenv("VISIBILITY_DBNAME"))
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	dir := os.Getenv("RESULTS")
	cfg := filepath.Join(dir, "parent.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte("worker.perNamespaceWorkerCount:\n  - value: 1\nsystem.enableActivityEagerExecution:\n  - value: false\n"), 0600))
	t.Setenv("DYNAMIC_CONFIG", cfg)
	env, err := serverEnvironment()
	require.NoError(t, err)
	env = append(env, "GITHUB_ACTIONS=true")
	impl := map[string]string{"frontend": cluster.Go, "matching": cluster.Go, "history": cluster.Go, "worker": kind}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: dir, Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	require.NoError(t, err)
	defer c.Kill()
	first := c.PIDs()
	require.NoError(t, c.StopService("worker"))
	const ns = "evals-unrelayed"
	const system = "temporal-system"
	const queue = "temporal-sys-processor-parent-close-policy"
	const owner = "temporal-system@127.0.0.1:7239"
	const processor = "temporal-sys-parent-close-policy-workflow"
	sys, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: system})
	require.NoError(t, err)
	defer sys.Close()
	_, err = sys.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	require.Eventually(t, func() bool {
		_, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns})
		return err == nil
	}, 40*time.Second, 250*time.Millisecond)
	info, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	app := worker.New(cli, "family", worker.Options{})
	app.RegisterWorkflow(deliveryParent)
	app.RegisterWorkflow(deliveryChild)
	require.NoError(t, app.Start())
	defer app.Stop()
	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "policy-parent", TaskQueue: "family"}, deliveryParent)
	require.NoError(t, err)
	ids := map[string]string{}
	require.NoError(t, run.Get(ctx, &ids))
	require.Len(t, ids, 11)
	ids[run.GetID()] = run.GetRunID()
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/"+os.Getenv("DBNAME")+"?sslmode=disable")
	require.NoError(t, err)
	defer db.Close(ctx)
	var wid, rid string
	require.Eventually(t, func() bool {
		return db.QueryRow(ctx, "SELECT workflow_id,encode(run_id,'hex')::uuid::text FROM executions e JOIN namespaces n ON e.namespace_id=n.id WHERE n.name='temporal-system' AND workflow_id LIKE 'parent-close-policy-workflow-%' AND next_event_id=4").Scan(&wid, &rid) == nil
	}, 30*time.Second, 100*time.Millisecond)
	read := func(cl client.Client, id, runID, label string) *history.History {
		it := cl.GetWorkflowHistory(ctx, id, runID, false, enum.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		h := &history.History{}
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			require.EqualValues(t, len(h.Events)+1, e.EventId)
			h.Events = append(h.Events, e)
		}
		raw, err := proto.Marshal(h)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, label+".pb"), raw, 0600))
		var next int64
		require.NoError(t, db.QueryRow(ctx, "SELECT next_event_id FROM executions WHERE run_id=uuid_send($1::text::uuid)", runID).Scan(&next))
		require.EqualValues(t, len(h.Events)+1, next)
		return h
	}
	before := read(sys, wid, rid, "scheduled")
	require.Len(t, before.Events, 3)
	require.Equal(t, processor, before.Events[0].GetWorkflowExecutionStartedEventAttributes().GetWorkflowType().GetName())
	require.Equal(t, queue, before.Events[0].GetWorkflowExecutionStartedEventAttributes().GetTaskQueue().GetName())
	sig := before.Events[1].GetWorkflowExecutionSignaledEventAttributes()
	require.Equal(t, "ParentClosePolicyProcessorChannelName", sig.GetSignalName())
	require.NoError(t, checkDeliveryPayload(sig.Input, ids, ns, info.NamespaceInfo.Id))
	require.Equal(t, enum.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, before.Events[2].EventType)
	require.NoError(t, c.StartService(ctx, "worker"))
	pids := c.PIDs()
	require.NotEqual(t, first["worker"], pids["worker"])
	for role, binary := range impl {
		path, err := verifiedExecutable(pids[role], binary)
		require.NoError(t, err)
		if role != "worker" {
			require.Equal(t, first[role], pids[role])
		}
		t.Logf("%s pid=%d exe=%s", role, pids[role], path)
	}
	require.NoError(t, sys.GetWorkflow(ctx, wid, rid).Get(ctx, nil))
	after := read(sys, wid, rid, "completed")
	require.Len(t, after.Events, 12)
	for i, event := range before.Events {
		require.True(t, proto.Equal(event, after.Events[i]))
	}
	for _, i := range []int{3, 9} {
		require.Equal(t, owner, after.Events[i].GetWorkflowTaskStartedEventAttributes().GetIdentity())
		require.Equal(t, owner, after.Events[i+1].GetWorkflowTaskCompletedEventAttributes().GetIdentity())
	}
	scheduled := after.Events[5].GetActivityTaskScheduledEventAttributes()
	require.Equal(t, queue, scheduled.GetTaskQueue().GetName())
	require.Equal(t, "temporal-sys-parent-close-policy-activity", scheduled.GetActivityType().GetName())
	require.NoError(t, checkDeliveryPayload(scheduled.Input, ids, ns, info.NamespaceInfo.Id))
	start := after.Events[6].GetActivityTaskStartedEventAttributes()
	require.Equal(t, owner, start.GetIdentity())
	require.EqualValues(t, 1, start.Attempt)
	require.Equal(t, owner, after.Events[7].GetActivityTaskCompletedEventAttributes().GetIdentity())
	require.Equal(t, enum.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, after.Events[11].EventType)
	for _, k := range []enum.TaskQueueType{enum.TASK_QUEUE_TYPE_WORKFLOW, enum.TASK_QUEUE_TYPE_ACTIVITY} {
		for _, q := range []string{queue, "default-worker-tq", "temporal-sys-dlq-activity-tq"} {
			if kind == cluster.Go && q != queue {
				continue
			}
			r, err := sys.WorkflowService().DescribeTaskQueue(ctx, &ws.DescribeTaskQueueRequest{Namespace: system, TaskQueue: &taskqueue.TaskQueue{Name: q}, TaskQueueType: k})
			require.NoError(t, err)
			if q == queue {
				require.Len(t, r.Pollers, 1)
				require.Equal(t, owner, r.Pollers[0].Identity)
			} else {
				require.Empty(t, r.Pollers)
			}
		}
	}
	require.NoError(t, c.StopService("worker"))
	for id, runID := range ids {
		w := cli.GetWorkflow(ctx, id, runID)
		switch id {
		case "policy-parent":
			continue
		case "policy-default", "policy-terminate":
			require.True(t, temporal.IsTerminatedError(w.Get(ctx, nil)))
		case "policy-cancel":
			require.True(t, temporal.IsCanceledError(w.Get(ctx, nil)))
		default:
			d, err := cli.DescribeWorkflowExecution(ctx, id, runID)
			require.NoError(t, err)
			require.Equal(t, enum.WORKFLOW_EXECUTION_STATUS_RUNNING, d.WorkflowExecutionInfo.Status)
			require.NoError(t, cli.SignalWorkflow(ctx, id, runID, "release", id))
			var result string
			require.NoError(t, w.Get(ctx, &result))
			require.Equal(t, id, result)
		}
		h := read(cli, id, runID, id)
		require.Equal(t, run.GetRunID(), h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetParentWorkflowExecution().GetRunId())
		if id == "policy-default" || id == "policy-terminate" {
			end := h.Events[len(h.Events)-1].GetWorkflowExecutionTerminatedEventAttributes()
			require.Equal(t, processor, end.GetIdentity())
			require.Equal(t, "by parent close policy", end.Reason)
		}
		requests := 0
		for _, e := range h.Events {
			if x := e.GetWorkflowExecutionCancelRequestedEventAttributes(); x != nil {
				requests++
				require.Equal(t, "policy-cancel", id)
				require.Equal(t, processor, x.Identity)
				require.Equal(t, run.GetRunID(), x.ExternalWorkflowExecution.GetRunId())
			}
		}
		if id == "policy-cancel" {
			require.Equal(t, 1, requests)
		}
	}
	read(cli, run.GetID(), run.GetRunID(), run.GetID())
	var count, pending int
	require.NoError(t, db.QueryRow(ctx, "SELECT count(*),(SELECT count(*) FROM activity_info_maps a JOIN executions e USING(run_id) WHERE e.workflow_id LIKE 'parent-close-policy-workflow-%') FROM executions WHERE workflow_id LIKE 'parent-close-policy-workflow-%'").Scan(&count, &pending))
	require.Equal(t, 1, count)
	require.Zero(t, pending)
	t.Logf("original=%s workflow=%s queue=%s owner=%s", rid, wid, queue, owner)
	t.Log("verified original=1 events=3->12 attempt=1 terminated=2 canceled=1 survived=8 pending=0")
}
