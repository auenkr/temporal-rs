package main

import (
	"context"
	"fmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	rep "go.temporal.io/api/replication/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

type progressRoute struct{ Queue, Name string }

func restartWaitStandby(ctx context.Context, b *restoreCluster) error {
	// Pinned Go starts Frontend alone and looks back 20s for ringpop
	// seeds across all roles. Its own address is reused, but History and
	// Matching cannot answer until Frontend reports ready.
	db := &workerCluster{restoreCluster: b}
	started := time.Now()
	err := awaitRestoreFor(ctx, 30*time.Second, "standby bootstrap peers expired", func(call context.Context) error {
		remaining, err := db.sql(call, `SELECT count(*) FROM cluster_membership
WHERE last_heartbeat > (clock_timestamp() AT TIME ZONE 'UTC') - interval '20 seconds'
  AND NOT (rpc_address = '127.0.0.1' AND rpc_port = 7933)`)
		if err != nil {
			return err
		}
		if remaining != "0" {
			return fmt.Errorf("%s standby peers still eligible for bootstrap", remaining)
		}
		return nil
	})
	if err != nil {
		return err
	}
	fmt.Printf("standby restart waited %s for ringpop seeds\n", time.Since(started))
	return b.startWithPeers(ctx, 1000, "wait-progress")
}

func progressDriver(ctx workflow.Context, route progressRoute, ns string, minimum int64, attempts int32) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: route.Queue, WaitForCancellation: true, HeartbeatTimeout: 8 * time.Second, StartToCloseTimeout: 3 * time.Minute, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: attempts}})
	if route.Name == "WaitCatchup" || route.Name == "ShardedWaitCatchup" {
		return workflow.ExecuteActivity(ctx, route.Name, map[string]any{"Namespace": ns, "CatchupCluster": "standby", "TargetCluster": "replica"}).Get(ctx, nil)
	}
	return workflow.ExecuteActivity(ctx, route.Name, map[string]any{"Namespace": ns, "RemoteCluster": "standby", "ShardCount": 4, "WaitForTaskIds": map[string]int64{"1": minimum}, "AllowedLaggingTasks": 1000000000, "AllowedLagging": 0}).Get(ctx, nil)
}

func TestMigrationWaitProgress(t *testing.T) {
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "SQL_PLUGIN": "postgres12", "EVALS_SCENARIO": "wait_progress"} {
		require.Equal(t, v, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	require.NoError(t, os.MkdirAll(filepath.Join(os.Getenv("RESULTS"), "namespace-logs"), 0700))
	a, b := &restoreCluster{name: "active"}, &restoreCluster{name: "standby"}
	defer func() { require.NoError(t, a.close()) }()
	defer func() { require.NoError(t, b.close()) }()
	require.NoError(t, a.startWithPeers(ctx, 0, "wait-progress"))
	require.NoError(t, b.startWithPeers(ctx, 1000, "wait-progress"))
	extended := os.Getenv("EVALS_WAIT_RUST_HISTORY") != ""
	target := &restoreCluster{name: "replica"}
	pairs := [][2]*restoreCluster{{a, b}, {b, a}}
	members := []*rep.ClusterReplicationConfig{{ClusterName: "active"}, {ClusterName: "standby"}}
	if extended {
		require.Contains(t, []string{"active", "standby", "both"}, os.Getenv("EVALS_WAIT_RUST_HISTORY"))
		defer func() { require.NoError(t, target.close()) }()
		require.NoError(t, target.startWithPeers(ctx, 2000, "wait-progress"))
		pairs = append(pairs, [2]*restoreCluster{a, target}, [2]*restoreCluster{target, a})
		members = append(members, &rep.ClusterReplicationConfig{ClusterName: "replica"})
	}
	db := &workerCluster{restoreCluster: a}
	for _, pair := range pairs {
		_, err := pair[0].operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{FrontendAddress: pair[1].address, EnableRemoteClusterConnection: true, EnableReplication: true})
		require.NoError(t, err)
	}
	ns := "evals-migration-" + uuid.NewString()
	bootstrap := "evals-migration-" + uuid.NewString()
	_, err := b.workflow.RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: bootstrap, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
	require.NoError(t, err)
	var owner *exec.Cmd
	defer func() {
		if owner != nil && owner.ProcessState == nil {
			_ = owner.Process.Kill()
			_ = owner.Wait()
		}
	}()
	launch := func(c *restoreCluster, kind, label, scope string) {
		require.Nil(t, owner)
		old := c.env
		c.env = append(c.env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+scope, "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1", "TEMPORAL_WORKER_MIGRATION_COUNTS=1", "TEMPORAL_WORKER_MIGRATION_WATERMARK_NAMESPACE="+scope, "TEMPORAL_WORKER_MIGRATION_WAIT_CLUSTER=standby", "EVALS_SEED_WORKER_NAMESPACE="+scope)
		if extended {
			c.env = append(c.env, "TEMPORAL_WORKER_MIGRATION_CATCHUP_TARGET=replica")
		}
		binary := map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}[kind]
		owner, err = c.launch(ctx, binary, label, "worker")
		c.env = old
		require.NoError(t, err)
		_, err = verifiedExecutable(owner.Process.Pid, kind)
		require.NoError(t, err)
		t.Logf("owner=%s kind=%s pid=%d scope=%s", label, kind, owner.Process.Pid, scope)
	}
	stop := func(crash bool) {
		pid := owner.Process.Pid
		if crash {
			require.NoError(t, owner.Process.Kill())
			require.Error(t, owner.Wait())
			require.Equal(t, -1, owner.ProcessState.ExitCode())
		} else {
			require.NoError(t, stopRestoreServer(owner))
		}
		_, err := os.Stat(fmt.Sprintf("/proc/%d", pid))
		require.True(t, os.IsNotExist(err))
		owner = nil
	}
	launch(b, "go", "namespace-bootstrap", bootstrap)
	require.NoError(t, awaitRestore(ctx, "registered global wait namespace", func(call context.Context) error {
		_, e := a.workflow.RegisterNamespace(call, &ws.RegisterNamespaceRequest{Namespace: ns, IsGlobalNamespace: true, ActiveClusterName: "active", Clusters: members, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		return e
	}))
	require.NoError(t, b.waitState(ctx, ns, enums.NAMESPACE_STATE_REGISTERED, ""))
	stop(false)
	if extended {
		_, err = target.workflow.RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: bootstrap, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		require.NoError(t, err)
		launch(target, "go", "namespace-bootstrap", bootstrap)
		require.NoError(t, target.waitState(ctx, ns, enums.NAMESPACE_STATE_REGISTERED, ""))
		stop(false)
	}
	desc, err := a.workflow.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	if os.Getenv("EVALS_QUEUE_STATE") == "1" {
		queuedState(t, ctx, a, b, ns, desc.NamespaceInfo.Id, launch, stop)
		return
	}
	cli, err := client.DialContext(ctx, client.Options{HostPort: a.address, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	const queue = "evals-progress-driver"
	driver := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(progressDriver)
	require.NoError(t, driver.Start())
	defer func() {
		if driver != nil {
			driver.Stop()
		}
	}()
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	hc := hs.NewHistoryServiceClient(conn)
	status := func() (int64, int64) {
		var ack, max int64
		require.Eventually(t, func() bool {
			call, end := context.WithTimeout(ctx, 2*time.Second)
			defer end()
			s, e := hc.GetReplicationStatus(call, &hs.GetReplicationStatusRequest{RemoteClusters: []string{"standby"}})
			if e != nil || len(s.Shards) != 4 {
				return false
			}
			seen := map[int32]bool{}
			for _, sh := range s.Shards {
				r := sh.RemoteClusters["standby"]
				if r == nil || r.AckedTaskId <= 0 {
					return false
				}
				seen[sh.ShardId] = true
				if sh.ShardId == 1 {
					ack, max = r.AckedTaskId, sh.MaxReplicationTaskId
				}
			}
			return len(seen) == 4 && seen[1]
		}, 90*time.Second, time.Second, "initial native acknowledgements")
		return ack, max
	}
	const def = primitives.DefaultWorkerTaskQueue
	routes := []progressRoute{{def, "WaitReplication"}, {def, "ShardedWaitReplication"}, {primitives.MigrationActivityTQ, "WaitReplication"}, {primitives.MigrationShardedActivityTQ, "ShardedWaitReplication"}}
	var handovers []progressRoute
	if extended {
		for _, r := range routes {
			prefix := ""
			if r.Name == "ShardedWaitReplication" {
				prefix = "Sharded"
			}
			routes = append(routes, progressRoute{r.Queue, prefix + "WaitCatchup"})
			handovers = append(handovers, progressRoute{r.Queue, prefix + "WaitHandover"})
		}
	}
	host, err := os.Hostname()
	require.NoError(t, err)
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	for wave, pair := range [][2]string{{"rust", "go"}, {"go", "rust"}} {
		status()
		require.NoError(t, b.close())
		*b = restoreCluster{name: "standby"}
		req := smokeStartRequest(ns)
		req.WorkflowId = shardOnePrefixed(desc.NamespaceInfo.Id, "wait-progress-")
		req.WorkflowExecutionTimeout = durationpb.New(15 * time.Minute)
		start, e := a.workflow.StartWorkflowExecution(ctx, req)
		require.NoError(t, e)
		run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
		require.NoError(t, uuid.Validate(run.RunId))
		raw, e := db.sql(ctx, fmt.Sprintf("SELECT max(task_id) FROM replication_tasks WHERE shard_id=1 AND position(convert_to('%s','UTF8') IN data)>0", run.RunId))
		require.NoError(t, e)
		minimum, e := strconv.ParseInt(raw, 10, 64)
		require.NoError(t, e)
		behind := func() {
			ack, max := status()
			t.Logf("wave=%d frozen ack=%d required=%d max=%d", wave, ack, minimum, max)
			require.Less(t, ack, minimum)
			require.GreaterOrEqual(t, max, minimum)
		}
		if extended {
			want, e := fullLocalHistory(local, a.workflow, ns, run)
			require.NoError(t, e)
			require.NoError(t, awaitRestore(local, "reference cluster received task", func(call context.Context) error {
				got, e := fullLocalHistory(call, target.workflow, ns, run)
				if e != nil || !proto.Equal(want, got) {
					return fmt.Errorf("reference history mismatch: %v", e)
				}
				s, e := hc.GetReplicationStatus(call, &hs.GetReplicationStatusRequest{RemoteClusters: []string{"replica"}})
				if e != nil {
					return e
				}
				for _, sh := range s.Shards {
					if sh.ShardId == 1 && sh.RemoteClusters["replica"].GetAckedTaskId() >= minimum {
						t.Logf("reference ack=%d minimum=%d", sh.RemoteClusters["replica"].GetAckedTaskId(), minimum)
						return nil
					}
				}
				return fmt.Errorf("reference cluster below minimum %d", minimum)
			}))
		}
		behind()
		launch(a, pair[0], fmt.Sprintf("sender-%d", wave), ns)
		submit := func(route progressRoute, n int32) client.WorkflowRun {
			r, e := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: 5 * time.Minute}, progressDriver, route, ns, minimum, n)
			require.NoError(t, e)
			return r
		}
		var runs []client.WorkflowRun
		for _, route := range routes {
			runs = append(runs, submit(route, 2))
		}
		var pending []client.WorkflowRun
		for _, route := range handovers {
			pending = append(pending, submit(route, 2))
		}
		timeoutRoute := routes[2]
		if extended {
			timeoutRoute = routes[6]
		}
		timeout := submit(timeoutRoute, 1)
		heartbeat := func(r client.WorkflowRun, attempt int32) {
			require.Eventually(t, func() bool {
				d, e := cli.DescribeWorkflowExecution(ctx, r.GetID(), r.GetRunID())
				if e != nil || len(d.PendingActivities) != 1 {
					return false
				}
				p := d.PendingActivities[0]
				return p.Attempt == attempt && p.LastWorkerIdentity == "temporal-system@"+host && p.LastHeartbeatTime != nil && p.LastStartedTime != nil && p.LastHeartbeatTime.AsTime().After(p.LastStartedTime.AsTime()) && len(p.HeartbeatDetails.GetPayloads()) == 0
			}, 55*time.Second, 200*time.Millisecond, "heartbeat attempt %d run %s", attempt, r.GetRunID())
		}
		for _, r := range runs {
			heartbeat(r, 1)
		}
		for _, r := range pending {
			heartbeat(r, 1)
		}
		heartbeat(timeout, 1)
		behind()
		stop(true)
		launch(a, pair[1], fmt.Sprintf("receiver-%d", wave), ns)
		for _, r := range runs {
			heartbeat(r, 2)
		}
		for i, r := range pending {
			heartbeat(r, 2)
			require.NoError(t, cli.CancelWorkflow(ctx, r.GetID(), r.GetRunID()))
			require.True(t, temporal.IsCanceledError(r.Get(ctx, nil)))
			h := cli.GetWorkflowHistory(ctx, r.GetID(), r.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var started int64
			var canceled int
			for h.HasNext() {
				ev, e := h.Next()
				require.NoError(t, e)
				if x := ev.GetActivityTaskStartedEventAttributes(); x != nil {
					started = ev.EventId
					require.EqualValues(t, 2, x.Attempt)
					require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, x.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
				}
				if x := ev.GetActivityTaskCanceledEventAttributes(); x != nil {
					require.Positive(t, started)
					require.Equal(t, started, x.StartedEventId)
					canceled++
				}
			}
			require.Equal(t, 1, canceled)
			t.Logf("handover canceled=%s-to-%s route=%v attempt=2", pair[0], pair[1], handovers[i])
		}
		behind()
		require.Error(t, timeout.Get(ctx, nil))
		it := cli.GetWorkflowHistory(ctx, timeout.GetID(), timeout.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var timed int
		for it.HasNext() {
			ev, e := it.Next()
			require.NoError(t, e)
			if x := ev.GetActivityTaskTimedOutEventAttributes(); x != nil {
				require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, x.Failure.GetTimeoutFailureInfo().GetTimeoutType())
				timed++
			}
		}
		require.Equal(t, 1, timed)
		require.NoError(t, restartWaitStandby(ctx, b))
		want, e := fullLocalHistory(local, a.workflow, ns, run)
		require.NoError(t, e)
		require.Len(t, want.Events, 2)
		require.NoError(t, awaitRestore(local, "native delivery and durable cursor", func(call context.Context) error {
			got, e := fullLocalHistory(call, b.workflow, ns, run)
			if e != nil || !proto.Equal(want, got) {
				return fmt.Errorf("local histories differ: %v", e)
			}
			_, next, e := pollCheckpoint(call)
			if e != nil || next <= minimum {
				return fmt.Errorf("cursor %d required >%d: %v", next, minimum, e)
			}
			return nil
		}))
		for i, r := range runs {
			require.NoError(t, r.Get(ctx, nil))
			it := cli.GetWorkflowHistory(ctx, r.GetID(), r.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var schedule, started, completed int64
			for it.HasNext() {
				ev, e := it.Next()
				require.NoError(t, e)
				if x := ev.GetActivityTaskScheduledEventAttributes(); x != nil {
					require.Zero(t, schedule)
					schedule = ev.EventId
					require.Equal(t, routes[i].Queue, x.TaskQueue.Name)
					require.Equal(t, routes[i].Name, x.ActivityType.Name)
				}
				if x := ev.GetActivityTaskStartedEventAttributes(); x != nil {
					require.Zero(t, started)
					started = ev.EventId
					require.Equal(t, schedule, x.ScheduledEventId)
					require.EqualValues(t, 2, x.Attempt)
					require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, x.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
				}
				if x := ev.GetActivityTaskCompletedEventAttributes(); x != nil {
					require.Zero(t, completed)
					completed = ev.EventId
					require.Equal(t, schedule, x.ScheduledEventId)
					require.Equal(t, started, x.StartedEventId)
				}
			}
			require.Positive(t, completed)
			ack, _ := status()
			require.GreaterOrEqual(t, ack, minimum)
			t.Logf("progress=%s-to-%s route=%v minimum=%d ack=%d attempt=2", pair[0], pair[1], routes[i], minimum, ack)
		}
		stop(false)
	}
	if os.Getenv("EVALS_WAIT_MARKERS") == "1" {
		driver.Stop()
		driver = nil
		verifyWaitMarkers(t, ctx, a, b, hc, ns, desc.NamespaceInfo.Id, nil)
	}
}

// Frontend fences workflow APIs during handover. Run registered handlers against
// History directly after stopping every Worker, without changing that fence.
func verifyWaitMarkers(t *testing.T, ctx context.Context, a, b *restoreCluster, hc hs.HistoryServiceClient, ns, nsID string, queued *stateHooks) {
	require.NoError(t, b.close())
	*b = restoreCluster{name: "standby"}
	req := smokeStartRequest(ns)
	req.WorkflowId = shardOnePrefixed(nsID, "marker-")
	req.WorkflowExecutionTimeout = durationpb.New(15 * time.Minute)
	start, err := a.workflow.StartWorkflowExecution(ctx, req)
	require.NoError(t, err)
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	want, err := fullLocalHistory(local, a.workflow, ns, run)
	require.NoError(t, err)
	require.Len(t, want.Events, 2)
	set := func(state enums.ReplicationState) error {
		call, end := context.WithTimeout(ctx, 10*time.Second)
		defer end()
		resp, e := a.workflow.UpdateNamespace(call, &ws.UpdateNamespaceRequest{Namespace: ns, ReplicationConfig: &rep.NamespaceReplicationConfig{State: state}})
		if e != nil {
			return e
		}
		if resp.ReplicationConfig.State != state || resp.ReplicationConfig.ActiveClusterName != "active" {
			return fmt.Errorf("unexpected replication configuration %v", resp.ReplicationConfig)
		}
		return nil
	}

	restored := false
	defer func() {
		if !restored && queued == nil {
			require.NoError(t, set(enums.REPLICATION_STATE_NORMAL))
		}
	}()
	if queued == nil {
		require.NoError(t, set(enums.REPLICATION_STATE_HANDOVER))
	} else {
		queued.start()
	}
	markers := map[int32]int64{}
	check := func(call context.Context, phase string) error {
		s, e := hc.GetReplicationStatus(call, &hs.GetReplicationStatusRequest{RemoteClusters: []string{"standby"}})
		if e != nil {
			return e
		}
		if len(s.Shards) != 4 {
			return fmt.Errorf("status count=%d", len(s.Shards))
		}
		seen := map[int32]bool{}
		for _, sh := range s.Shards {
			id := sh.ShardId
			if id < 1 || id > 4 || seen[id] {
				return fmt.Errorf("unexpected shard %d", id)
			}
			seen[id] = true
			m := sh.HandoverNamespaces[ns]
			if phase == "cleared" {
				if m != nil {
					return fmt.Errorf("marker retained on %d", id)
				}
				continue
			}
			r := sh.RemoteClusters["standby"]
			if m == nil || r == nil {
				return fmt.Errorf("phase=%s shard=%d namespace=%s marker=%v progress=%v", phase, id, ns, m, r)
			}
			goal := m.HandoverReplicationTaskId
			if goal <= 0 || goal == int64(1<<63-1) {
				return fmt.Errorf("shard %d unresolved marker=%d", id, goal)
			}
			if phase == "held" {
				if id == 1 && r.AckedTaskId >= goal {
					return fmt.Errorf("shard one already covered %d/%d", r.AckedTaskId, goal)
				}
				if prior, ok := markers[id]; ok && prior != goal {
					return fmt.Errorf("handover marker changed on shard %d from %d to %d", id, prior, goal)
				}
				markers[id] = goal
			} else {
				if goal != markers[id] || r.AckedTaskId < goal {
					return fmt.Errorf("shard %d marker %d prior %d ack %d", id, goal, markers[id], r.AckedTaskId)
				}
				_, scopes, e := mappedReaderScopes(call, int64(id), int64(id))
				if e != nil || len(scopes) != 1 || scopes[0].GetRange().GetInclusiveMin().GetTaskId() <= goal {
					return fmt.Errorf("shard %d cursor behind %d: %v %v", id, goal, scopes, e)
				}
			}
			t.Logf("marker phase=%s shard=%d goal=%d ack=%d", phase, id, goal, r.AckedTaskId)
		}
		return nil
	}
	require.NoError(t, awaitRestore(ctx, "all four real markers published with shard one held", func(call context.Context) error { return check(call, "held") }))
	var finish func()
	if queued != nil {
		queued.replace()
		require.NoError(t, check(ctx, "held"))
		finish = queued.finish
	} else {
		beat := filepath.Join(t.TempDir(), "marker-beat")
		env := append(os.Environ(), "MARKER_NAMESPACE="+ns, "MARKER_BEAT="+beat)
		probeCtx, end := context.WithTimeout(ctx, 150*time.Second)
		defer end()
		rust := exec.CommandContext(probeCtx, os.Getenv("RUST_MARKER_PROBE"), "--ignored", "--exact", "global::migration::wait_handover::tests::live_markers", "--nocapture")
		rust.Env = env
		rust.Stdout = os.Stdout
		rust.Stderr = os.Stderr
		require.NoError(t, rust.Start())
		defer func() {
			if rust.ProcessState == nil {
				_ = rust.Process.Kill()
				_ = rust.Wait()
			}
		}()
		require.Eventually(t, func() bool { _, e := os.Stat(beat); return e == nil }, 15*time.Second, 100*time.Millisecond)

		finish = func() {
			require.NoError(t, rust.Wait())
			goProbe := exec.CommandContext(probeCtx, os.Getenv("GO_MARKER_PROBE"), "-test.v", "-test.run", "^TestLiveHandoverMarkers$", "-test.timeout=30s")
			goProbe.Env = env
			goProbe.Stdout = os.Stdout
			goProbe.Stderr = os.Stderr
			require.NoError(t, goProbe.Run())
			require.NoError(t, set(enums.REPLICATION_STATE_NORMAL))

		}
	}
	if queued != nil && queued.cancelPrimary {
		finish()
		require.NoError(t, awaitRestore(ctx, "cancellation cleared markers before reconnect", func(call context.Context) error { return check(call, "cleared") }))
		require.NoError(t, restartWaitStandby(ctx, b))
		require.NoError(t, awaitRestore(ctx, "post-cancellation cursor covered held task", func(call context.Context) error {
			_, next, e := pollCheckpoint(call)
			if e != nil || next <= markers[1] {
				return fmt.Errorf("cursor=%d marker=%d err=%v", next, markers[1], e)
			}
			return nil
		}))
	} else {
		require.NoError(t, restartWaitStandby(ctx, b))
		require.NoError(t, awaitRestore(ctx, "all marker ACKs durable", func(call context.Context) error { return check(call, "covered") }))
		finish()
	}
	restored = true
	require.NoError(t, awaitRestore(local, "markers cleared and local standby history identical", func(call context.Context) error {
		if e := check(call, "cleared"); e != nil {
			return e
		}
		for _, peer := range []*restoreCluster{a, b} {
			got, e := fullLocalHistory(call, peer.workflow, ns, run)
			if e != nil || !proto.Equal(want, got) {
				return fmt.Errorf("%s marker history differs: %v", peer.name, e)
			}
		}
		return nil
	}))
}

type stateHooks struct {
	start, replace, finish func()
	cancelPrimary          bool
}

// A private control workflow remains available while the subject is fenced.
// Duplicate state requests exercise the Describe-before-Update no-op path.
func stateDriver(ctx workflow.Context, ns string, sharded bool, negative bool) (err error) {
	prefix, q := "", primitives.MigrationActivityTQ
	if sharded {
		prefix, q = "Sharded", primitives.MigrationShardedActivityTQ
	}
	change := func(parent workflow.Context, state enums.ReplicationState, queue string) error {
		call := workflow.WithActivityOptions(parent, workflow.ActivityOptions{TaskQueue: queue, StartToCloseTimeout: 20 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 3}})
		return workflow.ExecuteActivity(call, prefix+"UpdateNamespaceState", map[string]any{"Namespace": ns, "NewState": int32(state)}).Get(call, nil)
	}
	if negative {
		return change(ctx, enums.REPLICATION_STATE_HANDOVER, q)
	}
	defer func() {
		cleanup, done := workflow.NewDisconnectedContext(ctx)
		defer done()
		if e := change(cleanup, enums.REPLICATION_STATE_NORMAL, primitives.DefaultWorkerTaskQueue); e != nil {
			err = e
			return
		}
		if e := change(cleanup, enums.REPLICATION_STATE_NORMAL, q); e != nil {
			err = e
		}
	}()
	if err = change(ctx, enums.REPLICATION_STATE_HANDOVER, q); err != nil {
		return err
	}
	if err = change(ctx, enums.REPLICATION_STATE_HANDOVER, primitives.DefaultWorkerTaskQueue); err != nil {
		return err
	}
	if err = progressDriver(ctx, progressRoute{q, prefix + "WaitHandover"}, ns, 0, 2); err != nil {
		return err
	}
	var release bool
	workflow.GetSignalChannel(ctx, "durable").Receive(ctx, &release)
	return nil
}

func queuedState(t *testing.T, ctx context.Context, a, b *restoreCluster, ns, id string, launch func(*restoreCluster, string, string, string), stop func(bool)) {
	control := "evals-migration-" + uuid.NewString()
	_, err := a.workflow.RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: control, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	desc, err := a.workflow.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: control})
	require.NoError(t, err)
	require.False(t, desc.IsGlobalNamespace)
	require.NotEqual(t, id, desc.NamespaceInfo.Id)
	a.env = append(a.env, "TEMPORAL_WORKER_MIGRATION_STATE_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_STATE_ID="+id, "TEMPORAL_WORKER_MIGRATION_CONTROL_ID="+desc.NamespaceInfo.Id)
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	hc := hs.NewHistoryServiceClient(conn)
	cli, err := client.DialContext(ctx, client.Options{HostPort: a.address, Namespace: control})
	require.NoError(t, err)
	defer cli.Close()
	require.NoError(t, awaitRestore(ctx, "private control and native reader ready", func(call context.Context) error {
		if _, e := cli.CountWorkflow(call, &ws.CountWorkflowExecutionsRequest{Namespace: control}); e != nil {
			return e
		}
		_, next, e := pollCheckpoint(call)
		if e != nil || next <= 0 {
			return fmt.Errorf("reader=%d: %v", next, e)
		}
		return nil
	}))
	const queue = "evals-state-driver"
	driver := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(stateDriver)
	driver.RegisterWorkflow(progressDriver)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	submit := func(fn any, args ...any) client.WorkflowRun {
		r, e := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "state-" + uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: 4 * time.Minute}, fn, args...)
		require.NoError(t, e)
		return r
	}
	verify := func(state enums.ReplicationState) {
		d, e := a.workflow.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
		require.NoError(t, e)
		require.Equal(t, id, d.NamespaceInfo.Id)
		require.Equal(t, state, d.ReplicationConfig.State)
		require.Equal(t, "active", d.ReplicationConfig.ActiveClusterName)
		d, e = a.workflow.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: control})
		require.NoError(t, e)
		require.Equal(t, desc.NamespaceInfo.Id, d.NamespaceInfo.Id)
		require.False(t, d.IsGlobalNamespace)
	}
	beat := func(r client.WorkflowRun, attempt int32) {
		require.NoError(t, awaitRestoreFor(ctx, 45*time.Second, "queued handover heartbeat", func(call context.Context) error {
			d, e := cli.DescribeWorkflowExecution(call, r.GetID(), r.GetRunID())
			if e != nil {
				return e
			}
			if len(d.PendingActivities) != 1 {
				return fmt.Errorf("workflow %s status=%v pending=%v", r.GetRunID(), d.WorkflowExecutionInfo.Status, d.PendingActivities)
			}
			p := d.PendingActivities[0]
			if (p.ActivityType.Name == "WaitHandover" || p.ActivityType.Name == "ShardedWaitHandover") && p.Attempt == attempt && p.LastHeartbeatTime != nil && p.LastStartedTime != nil && p.LastHeartbeatTime.AsTime().After(p.LastStartedTime.AsTime()) && len(p.HeartbeatDetails.GetPayloads()) == 0 {
				return nil
			}
			return fmt.Errorf("expected wait attempt %d got %v", attempt, p)
		}))
	}
	for wave, pair := range [][2]string{{"rust", "go"}, {"go", "rust"}, {"rust", "go"}, {"go", "rust"}} {
		var mainRun, cancelRun client.WorkflowRun
		sharded := wave == 1 || wave == 2
		hooks := &stateHooks{cancelPrimary: wave >= 2}
		hooks.start = func() {
			launch(a, pair[0], fmt.Sprintf("state-sender-%d", wave), control)
			if pair[0] == "rust" {
				bad := submit(stateDriver, "evals-migration-"+uuid.NewString(), false, true)
				var app *temporal.ApplicationError
				require.ErrorAs(t, bad.Get(ctx, nil), &app)
				require.Equal(t, "InvalidArgument", app.Type())
				require.True(t, app.NonRetryable())
			}
			mainRun = submit(stateDriver, ns, sharded, false)
			beat(mainRun, 1)
			verify(enums.REPLICATION_STATE_HANDOVER)
			name := "ShardedWaitHandover"
			if sharded {
				name = "WaitHandover"
			}
			cancelRun = submit(progressDriver, progressRoute{primitives.DefaultWorkerTaskQueue, name}, ns, int64(0), int32(2))
			beat(cancelRun, 1)
		}
		hooks.replace = func() {
			stop(true)
			launch(a, pair[1], fmt.Sprintf("state-receiver-%d", wave), control)
			beat(mainRun, 2)
			beat(cancelRun, 2)
			require.NoError(t, cli.CancelWorkflow(ctx, cancelRun.GetID(), cancelRun.GetRunID()))
			require.True(t, temporal.IsCanceledError(cancelRun.Get(ctx, nil)))
			verify(enums.REPLICATION_STATE_HANDOVER)
		}
		hooks.finish = func() {
			if hooks.cancelPrimary {
				require.NoError(t, cli.CancelWorkflow(ctx, mainRun.GetID(), mainRun.GetRunID()))
				require.True(t, temporal.IsCanceledError(mainRun.Get(ctx, nil)))
			} else {
				require.NoError(t, cli.SignalWorkflow(ctx, mainRun.GetID(), mainRun.GetRunID(), "durable", true))
				require.NoError(t, mainRun.Get(ctx, nil))
			}
			verify(enums.REPLICATION_STATE_NORMAL)
			for _, r := range []client.WorkflowRun{mainRun, cancelRun} {
				it := cli.GetWorkflowHistory(ctx, r.GetID(), r.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var names []string
				var schedule, started int64
				var completed, canceled int
				for it.HasNext() {
					ev, e := it.Next()
					require.NoError(t, e)
					if x := ev.GetActivityTaskScheduledEventAttributes(); x != nil {
						schedule = ev.EventId
						names = append(names, x.ActivityType.Name)
					}
					if x := ev.GetActivityTaskStartedEventAttributes(); x != nil {
						require.Equal(t, schedule, x.ScheduledEventId)
						started = ev.EventId
						if name := names[len(names)-1]; name == "WaitHandover" || name == "ShardedWaitHandover" {
							require.EqualValues(t, 2, x.Attempt)
							require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, x.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
						} else {
							require.EqualValues(t, 1, x.Attempt)
						}
					}
					if x := ev.GetActivityTaskCompletedEventAttributes(); x != nil {
						require.Positive(t, started)
						require.Equal(t, schedule, x.ScheduledEventId)
						require.Equal(t, started, x.StartedEventId)
						completed++
					}
					if x := ev.GetActivityTaskCanceledEventAttributes(); x != nil {
						require.Positive(t, started)
						require.Equal(t, started, x.StartedEventId)
						canceled++
					}
				}
				if r.GetRunID() == mainRun.GetRunID() {
					prefix := ""
					if sharded {
						prefix = "Sharded"
					}
					update := prefix + "UpdateNamespaceState"
					require.Equal(t, []string{update, update, prefix + "WaitHandover", update, update}, names)
					if hooks.cancelPrimary {
						require.Equal(t, 4, completed)
						require.Equal(t, 1, canceled)
					} else {
						require.Equal(t, 5, completed)
						require.Zero(t, canceled)
					}
				} else {
					require.Equal(t, 1, canceled)
					require.Zero(t, completed)
				}
			}
			stop(false)
			t.Logf("queued state=%s-to-%s sharded=%t attempt=2 primary_canceled=%t normal=true", pair[0], pair[1], sharded, hooks.cancelPrimary)
		}
		verifyWaitMarkers(t, ctx, a, b, hc, ns, id, hooks)
	}
}
