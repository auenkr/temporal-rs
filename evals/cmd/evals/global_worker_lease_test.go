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
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	owner := os.Getenv("WORKER_IMPL")
	require.Contains(t, []string{"go", "rust"}, owner)
	ns := "temporal-system"
	env, err := serverEnvironment()
	require.NoError(t, err)
	if owner == "rust" {
		ns = "evals-global-" + uuid.NewString()
		env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns)
	}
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
	servers, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: os.Getenv("RESULTS"), Binaries: map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}})
	require.NoError(t, err)
	defer servers.Kill()
	initial := servers.PIDs()
	for service, kind := range impl {
		pid := initial[service]
		path, err := verifiedExecutable(pid, kind)
		require.NoError(t, err)
		args, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		require.NoError(t, err)
		require.Contains(t, string(args), "start\x00--service\x00"+service+"\x00")
		t.Logf("%s pid=%d exe=%s", service, pid, path)
	}
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	svc := cli.WorkflowService()
	if owner == "rust" {
		_, err = svc.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		require.NoError(t, err)
	}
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
	identities := map[string]string{}
	for queue, kind := range queues {
		require.Eventually(t, func() bool {
			res, err := svc.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &taskqueue.TaskQueue{Name: queue}, TaskQueueType: kind})
			if err != nil || len(res.Pollers) != 1 {
				return false
			}
			identities[queue] = res.Pollers[0].Identity
			return strings.HasPrefix(identities[queue], "temporal-system@")
		}, 30*time.Second, 300*time.Millisecond, queue)
		t.Logf("poller %s %s", queue, identities[queue])
	}
	first := map[string]*workerpb.WorkerHeartbeat{}
	renewed := map[string]bool{}
	group := ""
	var original lease
	deadline := time.Now().Add(145 * time.Second)
	for time.Now().Before(deadline) {
		list, err := svc.ListWorkers(ctx, &wf.ListWorkersRequest{Namespace: ns, IncludeSystemWorkers: true, PageSize: 100})
		require.NoError(t, err)
		for _, item := range list.GetWorkersInfo() {
			hb := item.GetWorkerHeartbeat()
			queue := hb.GetTaskQueue()
			if _, ok := queues[queue]; !ok {
				continue
			}
			prev := first[queue]
			if renewed[queue] || prev != nil && proto.Equal(prev.HeartbeatTime, hb.HeartbeatTime) {
				continue
			}
			t.Logf("lease queue=%s identity=%s group=%s key=%s pid=%s time=%s", queue, hb.WorkerIdentity, hb.GetHostInfo().GetWorkerGroupingKey(), hb.WorkerInstanceKey, hb.GetHostInfo().GetProcessId(), hb.HeartbeatTime.AsTime())
			require.Equal(t, identities[queue], hb.WorkerIdentity)
			require.Equal(t, fmt.Sprint(initial["worker"]), hb.GetHostInfo().GetProcessId())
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
				renewed[queue] = true
			}
		}
		if len(first) == len(queues) && original.run == "" {
			time.Sleep(time.Second)
			original = readLease(t, ctx, namespaceID, group)
			require.WithinDuration(t, time.Now().Add(90*time.Second), original.due, 10*time.Second)
			t.Logf("original %+v", original)
		}
		if len(renewed) == len(queues) {
			break
		}
		time.Sleep(time.Second)
	}
	require.Len(t, first, len(queues))
	require.Len(t, renewed, len(queues))
	require.Equal(t, initial, servers.PIDs())
	time.Sleep(time.Second)
	state := readLease(t, ctx, namespaceID, group)
	require.Equal(t, original.run, state.run)
	require.InDelta(t, 60, state.due.Sub(original.due).Seconds(), 5)
	t.Logf("renewed %+v", state)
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
	}
	time.Sleep(time.Until(state.due))
	for {
		current := readLease(t, ctx, namespaceID, group)
		require.Equal(t, state.run, current.run)
		require.True(t, time.Now().Before(state.due.Add(30*time.Second)))
		if current.due.IsZero() {
			break
		}
		require.Equal(t, state, current)
		time.Sleep(300 * time.Millisecond)
	}
	require.Equal(t, initial, servers.PIDs())
	t.Logf("expired in place after shutdown run=%s", state.run)
	t.Logf("verified global group=%s queues=%d", group, len(renewed))
}
