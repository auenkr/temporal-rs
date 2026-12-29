package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestGlobalWorkerLease(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "global_worker_lease" {
		t.Skip("isolated global worker")
	}
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "temporal_lease", os.Getenv("DBNAME"))
	turnover := os.Getenv("GLOBAL_TURNOVER") == "true"
	timeout := 7 * time.Minute
	if turnover {
		timeout = 23 * time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	owner := os.Getenv("WORKER_IMPL")
	require.Contains(t, []string{"go", "rust"}, owner)
	env, err := serverEnvironment()
	require.NoError(t, err)
	replacement := os.Getenv("GLOBAL_REPLACEMENT")
	overlay := replacement == "overlay"
	if overlay {
		replacement = map[string]string{"go": "rust", "rust": "go"}[owner]
	}
	require.Contains(t, []string{"", "none", "go", "rust"}, replacement)
	evalNS := "evals-global-" + uuid.NewString()
	if overlay {
		evalNS = "evals-global-crash"
	}
	if owner == "rust" || replacement == "rust" {
		env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+evalNS)
	}
	namespace := func(kind string) string {
		if kind == "rust" || overlay {
			return evalNS
		}
		return "temporal-system"
	}
	ns := namespace(owner)
	peers := os.Getenv("GLOBAL_PEERS")
	if peers == "" {
		peers = "go"
	}
	frontend, matching, split := strings.Cut(peers, "-")
	if !split {
		matching = frontend
	}
	require.Contains(t, []string{"go", "rust"}, frontend)
	require.Contains(t, []string{"go", "rust"}, matching)
	impl := map[string]string{"frontend": frontend, "history": os.Getenv("INITIAL_HISTORY"), "matching": matching, "worker": owner}
	cfg := cluster.Config{Impl: impl, Env: env, LogDir: os.Getenv("RESULTS"), Binaries: map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}}
	register := func(ctx context.Context) error {
		cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress})
		if err != nil {
			return err
		}
		defer cli.Close()
		_, err = cli.WorkflowService().RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: evalNS, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		return err
	}
	if overlay {
		cfg.GoWorkerBinary = os.Getenv("GO_SERVER") + "-worker"
		cfg.BeforeWorker = register
	}
	servers, err := cluster.Start(ctx, cfg)
	require.NoError(t, err)
	defer servers.Kill()
	initial := servers.PIDs()
	verify := func(service, kind string) {
		pid := initial[service]
		binary := cfg.Binaries[kind]
		if service == "worker" && kind == "go" && overlay {
			binary = cfg.GoWorkerBinary
		}
		path, err := verifyBinary(pid, binary)
		require.NoError(t, err)
		args, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		require.NoError(t, err)
		require.Contains(t, string(args), "start\x00--service\x00"+service+"\x00")
		t.Logf("%s pid=%d exe=%s", service, pid, path)
	}
	for service, kind := range impl {
		verify(service, kind)
	}
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	svc := cli.WorkflowService()
	if !overlay && (owner == "rust" || replacement == "rust") {
		require.NoError(t, register(ctx))
	}
	crashes, renewals := 0, 1
	if replacement == "go" || replacement == "rust" {
		crashes = 1
	}
	if turnover {
		require.Equal(t, 1, crashes)
		crashes, renewals = 3, 2
	}
	var retired []groupSample
	sample := observeGroup(t, ctx, svc, servers, ns, retired, renewals)
	for generation := 1; generation <= crashes; generation++ {
		old := sample
		old.crash = time.Now()
		require.NoError(t, servers.CrashService("worker"))
		oldPID := initial["worker"]
		delete(initial, "worker")
		require.Equal(t, initial, servers.PIDs())
		require.Equal(t, old.state, readLease(t, ctx, old.id, old.group))
		for _, hb := range old.beats {
			detail, err := svc.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: hb.WorkerInstanceKey})
			require.NoError(t, err)
			require.True(t, proto.Equal(hb, detail.GetWorkerInfo().GetWorkerHeartbeat()))
		}
		t.Logf("SIGKILL %s pid=%d ns=%s preserved three Running snapshots deadline=%v overlay=%t", owner, oldPID, ns, old.state.due, overlay)
		retired = append(retired, old)
		impl["worker"] = replacement
		require.NoError(t, servers.StartService(ctx, "worker"))
		initial["worker"] = servers.PIDs()["worker"]
		require.NotEqual(t, oldPID, initial["worker"])
		require.Equal(t, initial, servers.PIDs())
		verify("worker", replacement)
		ns = namespace(replacement)
		sample = observeGroup(t, ctx, svc, servers, ns, retired, renewals)
		for _, previous := range retired {
			require.Equal(t, ns == previous.ns, previous.id == sample.id)
			require.Equal(t, lease{run: previous.state.run}, readLease(t, ctx, previous.id, previous.group))
			if turnover {
				checkRetiredGroup(t, ctx, svc, previous, false)
			}
		}
		require.Equal(t, sample.state, readLease(t, ctx, sample.id, sample.group))
		t.Logf("replacement %s ns=%s retained renewed run=%s after crashed run=%s expired", replacement, ns, sample.state.run, old.state.run)
		owner, replacement = replacement, owner
	}
	first, state, namespaceID, group := sample.beats, sample.state, sample.id, sample.group
	stopping := time.Now()
	require.NoError(t, servers.StopService("worker"))
	stopped := time.Now()
	delete(initial, "worker")
	require.Equal(t, initial, servers.PIDs())
	require.True(t, stopped.Before(state.due))
	require.Equal(t, state, readLease(t, ctx, namespaceID, group))
	for queue, prior := range first {
		detail, err := svc.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: prior.WorkerInstanceKey})
		require.NoError(t, err)
		last := detail.GetWorkerInfo().GetWorkerHeartbeat()
		require.Equal(t, enums.WORKER_STATUS_SHUTTING_DOWN, last.GetStatus(), queue)
		require.Equal(t, group, last.GetHostInfo().GetWorkerGroupingKey())
		require.Equal(t, prior.WorkerInstanceKey, last.WorkerInstanceKey)
		require.Equal(t, queue, last.TaskQueue)
		require.Equal(t, prior.WorkerIdentity, last.WorkerIdentity)
		require.Equal(t, prior.HostInfo.ProcessId, last.GetHostInfo().GetProcessId())
		require.False(t, last.HeartbeatTime.AsTime().Before(stopping))
		require.False(t, last.HeartbeatTime.AsTime().After(stopped))
		require.True(t, proto.Equal(prior.StartTime, last.StartTime))
		first[queue] = last
	}
	awaitGroupExpiry(t, ctx, sample)
	if turnover {
		checkRetiredGroup(t, ctx, svc, sample, false)
		// Pinned Go evicts five-minute registry entries on a one-minute sweep.
		// Wait once for the youngest snapshot, then check every generation.
		time.Sleep(time.Until(stopped.Add(6*time.Minute + 5*time.Second)))
		for _, previous := range append(retired, sample) {
			checkRetiredGroup(t, ctx, svc, previous, true)
			require.Equal(t, lease{run: previous.state.run}, readLease(t, ctx, previous.id, previous.group))
		}
		require.Equal(t, initial, servers.PIDs())
		t.Logf("turnover complete generations=%d renewals=%d snapshots=%d", len(retired)+1, (len(retired)+1)*renewals, (len(retired)+1)*len(first))
	}
	require.Equal(t, initial, servers.PIDs())
	t.Logf("expired in place after shutdown run=%s", state.run)
	t.Logf("verified global group=%s queues=%d", group, len(first))
}

type groupSample struct {
	ns, id, group string
	state         lease
	beats         map[string]*workerpb.WorkerHeartbeat
	crash         time.Time
}

func checkRetiredGroup(t *testing.T, ctx context.Context, svc wf.WorkflowServiceClient, previous groupSample, evicted bool) {
	t.Helper()
	list, err := svc.ListWorkers(ctx, &wf.ListWorkersRequest{Namespace: previous.ns, IncludeSystemWorkers: true, PageSize: 100})
	require.NoError(t, err)
	require.Empty(t, list.GetNextPageToken())
	seen := map[string]bool{}
	for _, item := range list.GetWorkersInfo() {
		hb := item.GetWorkerHeartbeat()
		prior := previous.beats[hb.GetTaskQueue()]
		if prior == nil || hb.GetWorkerInstanceKey() != prior.WorkerInstanceKey {
			continue
		}
		require.False(t, evicted)
		require.False(t, seen[hb.TaskQueue])
		require.True(t, proto.Equal(prior, hb))
		seen[hb.TaskQueue] = true
	}
	for queue, hb := range previous.beats {
		detail, err := svc.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: previous.ns, WorkerInstanceKey: hb.WorkerInstanceKey})
		if evicted || !seen[queue] {
			require.GreaterOrEqual(t, time.Since(hb.HeartbeatTime.AsTime()), 5*time.Minute)
			var missing *serviceerror.NotFound
			require.ErrorAs(t, err, &missing)
			continue
		}
		require.NoError(t, err)
		require.True(t, proto.Equal(hb, detail.GetWorkerInfo().GetWorkerHeartbeat()))
	}
	t.Logf("registry group=%s retained=%d final=%t", previous.group, len(seen), evicted)
}

func observeGroup(t *testing.T, ctx context.Context, svc wf.WorkflowServiceClient, servers *cluster.Cluster, ns string, retired []groupSample, renewals int) groupSample {
	t.Helper()
	var old *groupSample
	if len(retired) > 0 {
		old = &retired[len(retired)-1]
	}
	initial := servers.PIDs()
	var namespaceID string
	require.Eventually(t, func() bool {
		desc, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
		if err != nil || !desc.GetNamespaceInfo().GetCapabilities().GetWorkerHeartbeats() {
			return false
		}
		namespaceID = desc.NamespaceInfo.Id
		return true
	}, 30*time.Second, 200*time.Millisecond)
	queues := map[string]enums.TaskQueueType{
		"default-worker-tq":                          enums.TASK_QUEUE_TYPE_WORKFLOW,
		"temporal-sys-dlq-activity-tq":               enums.TASK_QUEUE_TYPE_ACTIVITY,
		"temporal-sys-processor-parent-close-policy": enums.TASK_QUEUE_TYPE_WORKFLOW,
	}
	identities := map[string]map[string]bool{}
	for queue, kind := range queues {
		require.Eventually(t, func() bool {
			res, err := svc.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &taskqueue.TaskQueue{Name: queue}, TaskQueueType: kind})
			if err != nil || len(res.Pollers) == 0 || (old == nil && len(res.Pollers) != 1) {
				return false
			}
			identities[queue] = map[string]bool{}
			for _, poller := range res.Pollers {
				identities[queue][poller.Identity] = true
			}
			return true
		}, 30*time.Second, 300*time.Millisecond, queue)
		t.Logf("poller %s %v", queue, identities[queue])
	}
	first := map[string]*workerpb.WorkerHeartbeat{}
	renewed := map[string]bool{}
	group := ""
	var original lease
	expired := old == nil
	completed := 0
	deadline := time.Now().Add(145 * time.Second)
	for time.Now().Before(deadline) {
		list, err := svc.ListWorkers(ctx, &wf.ListWorkersRequest{Namespace: ns, IncludeSystemWorkers: true, PageSize: 100})
		require.NoError(t, err)
		require.Empty(t, list.GetNextPageToken())
		live := map[string]bool{}
		for _, item := range list.GetWorkersInfo() {
			hb := item.GetWorkerHeartbeat()
			queue := hb.GetTaskQueue()
			if _, ok := queues[queue]; !ok {
				continue
			}
			cached := false
			for _, prior := range retired {
				if hb.GetHostInfo().GetProcessId() == prior.beats[queue].HostInfo.ProcessId {
					require.Equal(t, prior.ns, ns)
					require.True(t, proto.Equal(prior.beats[queue], hb))
					cached = true
					break
				}
			}
			if cached {
				continue
			}
			require.Equal(t, fmt.Sprint(initial["worker"]), hb.GetHostInfo().GetProcessId())
			require.False(t, live[queue], "duplicate live queue %s", queue)
			live[queue] = true
			prev := first[queue]
			if prev != nil {
				require.Equal(t, prev.WorkerInstanceKey, hb.WorkerInstanceKey)
				require.Equal(t, prev.WorkerIdentity, hb.WorkerIdentity)
			}
			if renewed[queue] || prev != nil && proto.Equal(prev.HeartbeatTime, hb.HeartbeatTime) {
				continue
			}
			t.Logf("lease queue=%s identity=%s group=%s key=%s pid=%s time=%s", queue, hb.WorkerIdentity, hb.GetHostInfo().GetWorkerGroupingKey(), hb.WorkerInstanceKey, hb.GetHostInfo().GetProcessId(), hb.HeartbeatTime.AsTime())
			require.True(t, strings.HasPrefix(hb.WorkerIdentity, "temporal-system@"))
			if !identities[queue][hb.WorkerIdentity] && old != nil {
				res, err := svc.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &taskqueue.TaskQueue{Name: queue}, TaskQueueType: queues[queue]})
				require.NoError(t, err)
				for _, p := range res.Pollers {
					identities[queue][p.Identity] = true
				}
				if !identities[queue][hb.WorkerIdentity] {
					continue
				}
			}
			require.True(t, identities[queue][hb.WorkerIdentity])
			require.Equal(t, enums.WORKER_STATUS_RUNNING, hb.Status)
			require.NotEmpty(t, hb.WorkerInstanceKey)
			require.NotNil(t, hb.HeartbeatTime)
			if group == "" {
				group = uuid.MustParse(hb.HostInfo.WorkerGroupingKey).String()
			}
			require.Equal(t, group, hb.HostInfo.WorkerGroupingKey)
			detail, err := svc.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: hb.WorkerInstanceKey})
			require.NoError(t, err)
			require.True(t, proto.Equal(hb, detail.GetWorkerInfo().GetWorkerHeartbeat()))
			if prev == nil {
				for _, seen := range first {
					require.NotEqual(t, seen.WorkerInstanceKey, hb.WorkerInstanceKey)
				}
				first[queue] = hb
			} else {
				require.Equal(t, prev.WorkerInstanceKey, hb.WorkerInstanceKey)
				gap := hb.HeartbeatTime.AsTime().Sub(prev.HeartbeatTime.AsTime())
				require.InDelta(t, 60, gap.Seconds(), 5)
				require.True(t, proto.Equal(prev.StartTime, hb.StartTime))
				first[queue] = hb
				// A queue can register one tick before its siblings. Count only
				// beats after the first complete batch and its persisted lease.
				if original.run != "" {
					renewed[queue] = true
				}
			}
		}
		if len(first) == len(queues) && original.run == "" {
			// ListWorkers can straddle a batch while Matching updates its rows.
			var earliest, latest time.Time
			for _, hb := range first {
				at := hb.HeartbeatTime.AsTime()
				if earliest.IsZero() || at.Before(earliest) {
					earliest = at
				}
				if at.After(latest) {
					latest = at
				}
			}
			if latest.Sub(earliest) > 5*time.Second {
				time.Sleep(300 * time.Millisecond)
				continue
			}
			time.Sleep(time.Second)
			original = readLease(t, ctx, namespaceID, group)
			require.WithinDuration(t, time.Now().Add(90*time.Second), original.due, 10*time.Second)
			t.Logf("original %+v", original)
			if old != nil {
				require.True(t, time.Now().Before(old.state.due))
				require.Equal(t, old.state, readLease(t, ctx, old.id, old.group))
				for _, previous := range retired {
					require.NotEqual(t, previous.group, group)
					require.NotEqual(t, previous.state.run, original.run)
					for _, hb := range first {
						require.False(t, hb.StartTime.AsTime().Before(old.crash))
						for _, prior := range previous.beats {
							require.NotEqual(t, prior.WorkerInstanceKey, hb.WorkerInstanceKey)
						}
					}
				}
			}
		}
		// Go can report its first batch a minute after launch. The old deadline
		// can fall between replacement beats, so sample it independently.
		if !expired && !time.Now().Before(old.state.due) {
			awaitGroupExpiry(t, ctx, *old)
			expired = true
		}
		if len(renewed) == len(queues) {
			time.Sleep(time.Second)
			state := readLease(t, ctx, namespaceID, group)
			require.Equal(t, original.run, state.run)
			require.InDelta(t, 60, state.due.Sub(original.due).Seconds(), 5)
			completed++
			t.Logf("renewed tick=%d %+v", completed, state)
			original = state
			if completed == renewals {
				break
			}
			clear(renewed)
			deadline = time.Now().Add(75 * time.Second)
		}
		time.Sleep(time.Second)
	}
	require.Len(t, first, len(queues))
	require.Len(t, renewed, len(queues))
	require.Equal(t, initial, servers.PIDs())
	require.Equal(t, renewals, completed)
	if !expired {
		awaitGroupExpiry(t, ctx, *old)
	}
	return groupSample{ns: ns, id: namespaceID, group: group, state: original, beats: first}
}

func awaitGroupExpiry(t *testing.T, ctx context.Context, sample groupSample) {
	t.Helper()
	state, namespaceID, group := sample.state, sample.id, sample.group
	time.Sleep(time.Until(state.due))
	for {
		current := readLease(t, ctx, namespaceID, group)
		require.Equal(t, state.run, current.run)
		require.True(t, time.Now().Before(state.due.Add(30*time.Second)))
		if current.due.IsZero() {
			t.Logf("inactive run=%s observed %v after deadline", state.run, time.Since(state.due))
			break
		}
		require.Equal(t, state, current)
		time.Sleep(300 * time.Millisecond)
	}
}
