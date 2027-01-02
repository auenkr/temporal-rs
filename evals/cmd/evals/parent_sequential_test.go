package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	pcp "go.temporal.io/server/service/worker/parentclosepolicy"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func sequentialChild(ctx workflow.Context) error {
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, nil)
	return nil
}

func sequentialParent(ctx workflow.Context) ([]workflow.Execution, error) {
	var children []workflow.Execution
	for _, suffix := range []string{"terminate", "cancel", "abandon"} {
		opts := workflow.ChildWorkflowOptions{WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID + "-" + suffix, ParentClosePolicy: enums.PARENT_CLOSE_POLICY_ABANDON}
		var child workflow.Execution
		if err := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, opts), sequentialChild).GetChildWorkflowExecution().Get(ctx, &child); err != nil {
			return nil, err
		}
		children = append(children, child)
	}
	return children, nil
}

func TestParentSequential(t *testing.T) {
	pair := os.Getenv("PARENT_SWAP")
	if pair == "" {
		t.Skip("requires isolated SQL fixture")
	}
	require.Contains(t, []string{"go_go", "go_rust", "rust_go"}, pair)
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "5432", os.Getenv("SQL_PORT"))
	fixture := pair
	historyKind := os.Getenv("PARENT_HISTORY")
	if historyKind == "" {
		historyKind = cluster.Go
	}
	require.Contains(t, []string{cluster.Go, cluster.Rust}, historyKind)
	if historyKind == cluster.Rust {
		require.Equal(t, "parent_routing", os.Getenv("EVALS_SCENARIO"))
		fixture = "rh_" + pair
	}
	require.Equal(t, "temporal_parent_"+fixture, os.Getenv("DBNAME"))
	require.Equal(t, "temporal_visibility_parent_"+fixture, os.Getenv("VISIBILITY_DBNAME"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	dir := os.Getenv("RESULTS")
	cfg := filepath.Join(dir, "placement.yaml")
	settings := "worker.perNamespaceWorkerCount:\n  - value: 1\nsystem.enableParentClosePolicyWorker:\n  - value: true\nsystem.enableActivityEagerExecution:\n  - value: false\n"
	routing := os.Getenv("EVALS_SCENARIO") == "parent_routing"
	if routing {
		settings += "history.enableSignalWithStartRequestIdDeduplication:\n  - value: true\n"
		settings += "history.parentClosePolicyThreshold:\n  - value: 1\nhistory.numParentClosePolicySystemWorkflows:\n  - value: 1\n"
	}
	require.NoError(t, os.WriteFile(cfg, []byte(settings), 0600))
	t.Setenv("DYNAMIC_CONFIG", cfg)
	env, err := serverEnvironment()
	require.NoError(t, err)
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	previous := cluster.Services
	cluster.Services = []string{"matching", "history", "frontend"}
	defer func() { cluster.Services = previous }()
	impl := map[string]string{"matching": cluster.Go, "history": historyKind, "frontend": cluster.Go}
	peerBins := map[string]string{cluster.Go: bins[cluster.Go], cluster.Rust: os.Getenv("RUST_HISTORY")}
	ns := "evals-parent-" + uuid.NewString()
	var gate recoveryGate
	serviceEnv := map[string][]string{}
	if routing {
		serviceEnv["history"] = []string{"PARENT_GATE=" + gate.listen(t), "PARENT_NAMESPACE=" + ns, "PARENT_DROP_ACK=1"}
	}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: dir, Binaries: peerBins, ServiceEnv: serviceEnv})
	require.NoError(t, err)
	defer c.Kill()
	peers := c.PIDs()
	path, err := verifyBinary(peers["history"], peerBins[historyKind])
	require.NoError(t, err)
	t.Logf("history pid=%d exe=%s", peers["history"], path)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	var id string
	require.Eventually(t, func() bool {
		d, e := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
		if e != nil || d.IsGlobalNamespace {
			return false
		}
		id = d.NamespaceInfo.Id
		return id != ""
	}, 30*time.Second, 250*time.Millisecond)
	t.Logf("namespace=%s id=%s peers=%v", ns, id, peers)
	appQueue := "children-" + uuid.NewString()
	app := worker.New(cli, appQueue, worker.Options{})
	app.RegisterWorkflow(sequentialChild)
	app.RegisterWorkflow(sequentialParent)
	var children []workflow.Execution
	var run client.WorkflowRun
	const queue = "temporal-sys-processor-parent-close-policy"
	const processor = "temporal-sys-parent-close-policy-workflow"
	const signal = "ParentClosePolicyProcessorChannelName"
	if !routing {
		require.NoError(t, app.Start())
		func() {
			defer app.Stop()
			parent, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: appQueue}, sequentialParent)
			require.NoError(t, err)
			require.NoError(t, parent.Get(ctx, &children))
			require.Len(t, children, 3)
		}()
		parentInfo, err := cli.DescribeWorkflowExecution(ctx, children[0].ID, children[0].RunID)
		require.NoError(t, err)
		batch := pcp.Request{ParentExecution: parentInfo.WorkflowExecutionInfo.ParentExecution}
		require.NotEmpty(t, batch.ParentExecution.GetRunId())
		for i, p := range []enums.ParentClosePolicy{enums.PARENT_CLOSE_POLICY_TERMINATE, enums.PARENT_CLOSE_POLICY_REQUEST_CANCEL, enums.PARENT_CLOSE_POLICY_ABANDON} {
			batch.Executions = append(batch.Executions, pcp.RequestDetail{Namespace: ns, NamespaceID: id, WorkflowID: children[i].ID, RunID: children[i].RunID, Policy: p})
		}
		run, err = cli.SignalWithStartWorkflow(ctx, uuid.NewString(), signal, batch, client.StartWorkflowOptions{TaskQueue: queue}, processor)
		require.NoError(t, err)
		require.NoError(t, cli.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), signal, batch))
	}
	read := func(ex *common.WorkflowExecution, label string) []*history.HistoryEvent {
		it := cli.GetWorkflowHistory(ctx, ex.WorkflowId, ex.RunId, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		h := &history.History{}
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			require.EqualValues(t, len(h.Events)+1, e.EventId)
			h.Events = append(h.Events, e)
		}
		data, err := proto.Marshal(h)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, label+".pb"), data, 0600))
		return h.Events
	}
	var active *exec.Cmd
	defer func() {
		if active != nil && active.ProcessState == nil {
			active.Process.Kill()
			active.Wait()
		}
	}()
	start := func(kind, port, member string) {
		require.Nil(t, active)
		log, err := os.Create(filepath.Join(dir, kind+port+".log"))
		require.NoError(t, err)
		defer log.Close()
		cmd := exec.CommandContext(ctx, bins[kind], "--allow-no-auth", "start", "--service", "worker")
		cmd.Env = append(env, "TEMPORAL_WORKER_PARENT_CLOSE_NAMESPACE="+ns, "TEMPORAL_WORKER_PARENT_CLOSE_NAMESPACE_ID="+id, "WORKER_GRPC_PORT="+port, "WORKER_MEMBERSHIP_PORT="+member)
		cmd.Stdout, cmd.Stderr = log, log
		require.NoError(t, cmd.Start())
		active = cmd
		path, err := verifiedExecutable(cmd.Process.Pid, kind)
		require.NoError(t, err)
		t.Logf("started pid=%d exe=%s port=%s", cmd.Process.Pid, path, port)
	}
	stop := func() {
		require.NoError(t, active.Process.Signal(syscall.SIGTERM))
		require.NoError(t, active.Wait())
		t.Logf("reaped pid=%d", active.Process.Pid)
		active = nil
	}
	first, second, _ := strings.Cut(pair, "_")
	const a = "temporal-system@127.0.0.1:7239"
	const b = "temporal-system@127.0.0.1:7249"
	const recovered = "temporal-system@127.0.0.1:7259"
	finalOwner := b
	var proc *common.WorkflowExecution
	if routing {
		start(first, "7239", "6939")
		probe := func(owner string) string {
			canary, e := cli.SignalWithStartWorkflow(ctx, uuid.NewString(), signal, pcp.Request{}, client.StartWorkflowOptions{TaskQueue: queue}, processor)
			require.NoError(t, e)
			require.NoError(t, canary.Get(ctx, nil))
			var identities []string
			for _, event := range read(&common.WorkflowExecution{WorkflowId: canary.GetID(), RunId: canary.GetRunID()}, "canary-"+strings.ReplaceAll(owner, ":", "-")+"-"+canary.GetRunID()) {
				if x := event.GetWorkflowTaskCompletedEventAttributes(); x != nil {
					identities = append(identities, x.Identity)
				}
				if x := event.GetActivityTaskCompletedEventAttributes(); x != nil {
					identities = append(identities, x.Identity)
				}
			}
			require.Equal(t, []string{owner, owner, owner}, identities)
			return canary.GetRunID()
		}
		probe(a)
		app.RegisterWorkflow(routedParent)
		require.NoError(t, app.Start())
		func() {
			defer app.Stop()
			parent, e := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: appQueue}, routedParent)
			require.NoError(t, e)
			require.NoError(t, parent.Get(ctx, &children))
			require.Len(t, children, 3)
			gate.bind(t, ns, id, parent, children, active.Process.Pid)
		}()
		gate.blocked(t, ctx, cli, "predecessor still running")
		previousPID := active.Process.Pid
		stop()
		gate.reaped(t, previousPID)
		gate.blocked(t, ctx, cli, "no successor")
		start(second, "7249", "6949")
		gate.started(t, active.Process.Pid)
		gate.blocked(t, ctx, cli, "readiness unconfirmed")
		gate.stage(t, probe(b))
		stale := gate.decision
		gate.blocked(t, ctx, cli, "verified but uncommitted")
		gate.restart(t, ctx, cli)
		gate.blocked(t, ctx, cli, "replacement draining")
		stop()
		gate.reaped(t, stale.pid)
		gate.blocked(t, ctx, cli, "replacement vacant")
		start(second, "7259", "6959")
		finalOwner = recovered
		gate.started(t, active.Process.Pid)
		gate.blocked(t, ctx, cli, "replacement unverified")
		gate.stage(t, probe(recovered))
		current := gate.decision
		require.NotEqual(t, stale.pid, current.pid)
		require.NotEqual(t, stale.proof, current.proof)
		for _, bad := range []routeDecision{stale, {stale.epoch, current.handoff, current.proof, current.pid}, {current.epoch, stale.handoff, current.proof, current.pid}, {current.epoch, current.handoff, stale.proof, current.pid}, {current.epoch, current.handoff, current.proof, stale.pid}} {
			require.False(t, gate.grant(t, bad))
		}
		gate.blocked(t, ctx, cli, "five stale grants rejected")
		_, err = verifiedExecutable(active.Process.Pid, second)
		require.NoError(t, err)
		d, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
		require.NoError(t, err)
		require.False(t, d.IsGlobalNamespace)
		require.Equal(t, id, d.NamespaceInfo.Id)
		require.True(t, gate.grant(t, current))
		require.False(t, gate.grant(t, current))
		gate.beforeSend(t, ctx, cli, func() string { return probe(recovered) }, ns, id)
		gate.retryMissing(t, ctx, cli, func() string { return probe(recovered) }, ns, id)
		require.Eventually(t, func() bool {
			d, e := cli.DescribeWorkflowExecution(ctx, routeID, "")
			if e != nil {
				return false
			}
			proc = d.WorkflowExecutionInfo.Execution
			return true
		}, 60*time.Second, 100*time.Millisecond)
		run = cli.GetWorkflow(ctx, proc.WorkflowId, proc.RunId)
	} else {
		proc = &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
		require.Len(t, read(proc, "before"), 4)
		start(first, "7239", "6939")
	}
	require.Eventually(t, func() bool {
		d, e := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
		if e != nil || len(d.PendingActivities) != 1 {
			return false
		}
		a := d.PendingActivities[0]
		return a.Attempt == 2 && strings.Contains(a.GetLastFailure().GetMessage(), "synthetic lost parent reply")
	}, 70*time.Second, 100*time.Millisecond)
	if routing {
		gate.afterCommit(t, ctx, cli, proc, ns, id)
	} else {
		stop()
		require.Len(t, read(proc, "pending"), 7)
		start(second, "7249", "6949")
	}
	require.NoError(t, run.Get(ctx, nil))
	if routing {
		gate.finish(t)
	}
	stop()
	require.Equal(t, peers, c.PIDs())
	var owners []string
	var attempts []int32
	after := read(proc, "after")
	if routing {
		require.Len(t, after, 12)
		require.Equal(t, gate.receiptEvent(t), after[1].EventId)
		require.NotNil(t, after[1].GetWorkflowExecutionSignaledEventAttributes())
		gate.checkDuplicate(t, ctx, cli, ns, proc, after)
	}
	for _, e := range after {
		t.Logf("TRACE processor %s", e.EventType)
		if x := e.GetWorkflowTaskStartedEventAttributes(); x != nil {
			owners = append(owners, x.Identity)
		}
		if x := e.GetActivityTaskStartedEventAttributes(); x != nil {
			require.Equal(t, finalOwner, x.Identity)
			attempts = append(attempts, x.Attempt)
		}
		if x := e.GetActivityTaskScheduledEventAttributes(); x != nil {
			require.Equal(t, "temporal-sys-parent-close-policy-activity", x.ActivityType.Name)
			require.Equal(t, 10*time.Second, x.RetryPolicy.InitialInterval.AsDuration())
			require.Equal(t, 1.7, x.RetryPolicy.BackoffCoefficient)
		}
	}
	if routing {
		require.Equal(t, []string{recovered, recovered}, owners)
		require.Equal(t, []int32{2}, attempts)
	} else {
		require.Equal(t, []string{a, b, b}, owners)
		require.Equal(t, []int32{2, 1}, attempts)
	}
	t.Logf("TRACE owners=%v attempts=%v", owners, attempts)
	for i, child := range children {
		var effects []enums.EventType
		for _, e := range read(&common.WorkflowExecution{WorkflowId: child.ID, RunId: child.RunID}, child.ID) {
			if x := e.GetWorkflowExecutionTerminatedEventAttributes(); x != nil {
				require.Equal(t, processor, x.Identity)
				require.Equal(t, "by parent close policy", x.Reason)
				effects = append(effects, e.EventType)
			}
			if x := e.GetWorkflowExecutionCancelRequestedEventAttributes(); x != nil {
				require.Equal(t, processor, x.Identity)
				effects = append(effects, e.EventType)
			}
		}
		require.Equal(t, [][]enums.EventType{{enums.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED}, {enums.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED}, nil}[i], effects)
		d, err := cli.DescribeWorkflowExecution(ctx, child.ID, child.RunID)
		require.NoError(t, err)
		status := d.WorkflowExecutionInfo.Status
		want := enums.WORKFLOW_EXECUTION_STATUS_RUNNING
		if i == 0 {
			want = enums.WORKFLOW_EXECUTION_STATUS_TERMINATED
		}
		require.Equal(t, want, status)
		t.Logf("TRACE child=%d effects=%v status=%s", i, effects, status)
	}
}
