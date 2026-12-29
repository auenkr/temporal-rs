package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/common/primitives"
)

type restoreHosts struct {
	pids    map[string]int
	refresh [2]string
	seen    map[string]map[string]bool
}

func (h *restoreHosts) record(t *testing.T, kind, id string) {
	t.Helper()
	require.Contains(t, h.pids, id)
	if h.seen[kind] == nil {
		h.seen[kind] = map[string]bool{}
	}
	h.seen[kind][id] = true
}

func (h *restoreHosts) ready() bool {
	for _, key := range []string{"workflow", primitives.DefaultWorkerTaskQueue, primitives.DLQActivityTQ} {
		if len(h.seen[key]) != len(h.pids) {
			return false
		}
	}
	return true
}

func (h *restoreHosts) compete(t *testing.T, ctx context.Context, cl client.Client, env []string) {
	t.Helper()
	log, err := os.Create(filepath.Join(os.Getenv("RESULTS"), "competing-worker-rust.log"))
	require.NoError(t, err)
	defer log.Close()
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_SERVER"), "--allow-no-auth", "start", "--service", "worker")
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = append(append([]string{}, env...), "WORKER_GRPC_PORT=7249", "WORKER_MEMBERSHIP_PORT=6949", "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1")
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	_, err = verifiedExecutable(cmd.Process.Pid, cluster.Rust)
	require.NoError(t, err)
	host, err := os.Hostname()
	require.NoError(t, err)
	h.pids["temporal-system@"+host] = cmd.Process.Pid
	require.Len(t, h.pids, 2)
	for _, check := range []struct {
		queue string
		kind  enums.TaskQueueType
	}{
		{primitives.DefaultWorkerTaskQueue, enums.TASK_QUEUE_TYPE_WORKFLOW},
		{primitives.DefaultWorkerTaskQueue, enums.TASK_QUEUE_TYPE_ACTIVITY},
		{primitives.DLQActivityTQ, enums.TASK_QUEUE_TYPE_ACTIVITY},
	} {
		require.Eventually(t, func() bool {
			r, err := cl.WorkflowService().DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{
				Namespace: "evals-restore-control", TaskQueue: &tq.TaskQueue{Name: check.queue}, TaskQueueType: check.kind,
			})
			if err != nil || len(r.Pollers) != 2 {
				return false
			}
			return r.Pollers[0].Identity != r.Pollers[1].Identity && h.pids[r.Pollers[0].Identity] != 0 && h.pids[r.Pollers[1].Identity] != 0
		}, 45*time.Second, 250*time.Millisecond, check.queue)
		t.Logf("pollers queue=%s kind=%s hosts=%v", check.queue, check.kind, h.pids)
	}
}

func (h *restoreHosts) ledger(t *testing.T, seeds [2]map[string]string) {
	t.Helper()
	dir := os.Getenv("RESULTS")
	files, err := filepath.Glob(filepath.Join(dir, "refresh-*"))
	require.NoError(t, err)
	require.Len(t, files, 8)
	require.NotEqual(t, h.refresh[0], h.refresh[1])
	for i, runs := range seeds {
		for rid, wid := range runs {
			raw, err := os.ReadFile(filepath.Join(dir, "refresh-"+rid))
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("%d %s", h.pids[h.refresh[i]], wid), string(raw))
		}
		t.Logf("refresh owner=%s unique runs=%d", h.refresh[i], len(runs))
	}
}
