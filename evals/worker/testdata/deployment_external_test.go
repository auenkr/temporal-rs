package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/stretchr/testify/require"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	controller "go.temporal.io/auto-scaled-workers/wci/workflow"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
)

// Committed before external dispatch. No timeout or lease can clear a pending
// row. A completed operation also cannot be admitted a second time.
func claimExternal(ctx context.Context, target, key string) (bool, error) {
	db, err := resizeDB(ctx)
	if err != nil {
		return false, err
	}
	defer db.Close(ctx)
	tag, err := db.Exec(ctx, `INSERT INTO eval_external_dispatch(target,operation) VALUES($1,$2) ON CONFLICT DO NOTHING`, target, key)
	return tag.RowsAffected() == 1, err
}
func finishExternal(ctx context.Context, target, key string) error {
	db, err := resizeDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	tag, err := db.Exec(ctx, `UPDATE eval_external_dispatch SET finished=true WHERE target=$1 AND operation=$2 AND NOT finished`, target, key)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("missing pending dispatch")
	}
	return nil
}

// The independent fake service accepts absolute writes. Files model external
// state and a delayed request that survives the caller losing its connection.
func (p *launchProvider) externalResize(c net.Conn, owner, frame string) error {
	raw, err := hex.DecodeString(frame)
	var f []string
	if err != nil || json.Unmarshal(raw, &f) != nil || len(f) != 6 || f[1] != "eval-external" {
		return errors.New("invalid external request")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	key := resizeOperation(f)
	ok, err := claimExternal(ctx, resizeTarget, key)
	if err != nil {
		return err
	}
	// The unguarded control admits the newer request while the old one is unresolved.
	if f[3] == "blocked" || (f[3] == "old-2" && f[5] == "1") {
		if err = os.WriteFile(p.root+".unsafe", []byte(f[4]), 0600); err != nil {
			return err
		}
	}
	trace, err := os.OpenFile(filepath.Join(os.Getenv("RESULTS"), "resize-external.tsv"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer trace.Close()
	if _, err = fmt.Fprintf(trace, "%s %v dispatch=%t\n", owner, f, ok); err != nil {
		return err
	}
	if !ok {
		_, err = fmt.Fprintln(c, "dispatch blocked")
		return err
	}
	if f[3] == "old-7" {
		if err = os.WriteFile(p.root+".unsafe.pending", []byte(f[4]), 0600); err != nil {
			return err
		}
		return os.WriteFile(p.root+".external.pending", []byte(f[4]), 0600)
	}
	if err = os.WriteFile(p.root+".external", []byte(f[4]), 0600); err != nil {
		return err
	}
	if f[3] == "old-2" {
		return os.WriteFile(p.root+".terminal", []byte(key), 0600)
	} // Applied, reply lost.
	if err = finishExternal(ctx, resizeTarget, key); err != nil {
		return err
	}
	_, err = fmt.Fprintln(c, "ok")
	return err
}

func externalDriver(ctx workflow.Context, size int32) error {
	cfg, err := sdk.PreferProtoDataConverter.ToPayload(map[string]string{"service": "fixture", "receipts": "enabled", "external": "enabled"})
	if err != nil {
		return err
	}
	execute := func(id string, n, attempts int32) error {
		opts := workflow.ActivityOptions{ActivityID: id, TaskQueue: "eval-cleanup-controller", StartToCloseTimeout: 15 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: attempts, InitialInterval: 12 * time.Second}}
		req := controller.UpdateWorkerSetSizeActivityRequest{RequestContext: controller.RequestContext{DeploymentName: "demo"}, ComputeConfig: &iface.ComputeProviderSpec{ProviderType: "eval-set", Config: cfg}, UpdatedSize: n}
		return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), "UpdateWorkerSetSize", &req).Get(ctx, nil)
	}
	for _, id := range []string{"old-" + fmt.Sprint(size), "blocked"} {
		n, attempts := size, int32(2)
		if id == "blocked" {
			n, attempts = 4, 1
		}
		err = execute(id, n, attempts)
		var failure *temporal.ApplicationError
		if !errors.As(err, &failure) || failure.Type() != "UpdateWorkerSetSizeFailed" || failure.Message() != "dispatch blocked" {
			return errors.New("expected durable dispatch block")
		}
	}
	var drained bool
	workflow.GetSignalChannel(ctx, "drained").Receive(ctx, &drained)
	return execute("fresh", 4, 1)
}

func checkExternal(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, ns string, p *launchProvider) {
	db, err := resizeDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	_, err = db.Exec(ctx, `CREATE TABLE eval_external_dispatch(target text NOT NULL, operation text NOT NULL, finished boolean NOT NULL DEFAULT false, PRIMARY KEY(target,operation)); CREATE UNIQUE INDEX one_pending ON eval_external_dispatch(target) WHERE NOT finished`)
	require.NoError(t, err)
	read := func(path string) string { data, err := os.ReadFile(path); require.NoError(t, err); return string(data) }
	capacity := p.root + ".external"
	require.NoError(t, os.WriteFile(capacity, []byte("3"), 0600))
	trace := filepath.Join(os.Getenv("RESULTS"), "resize-external.tsv")
	expected := ""
	var goWorker worker.Worker
	defer func() {
		if goWorker != nil {
			goWorker.Stop()
		}
	}()
	for _, size := range []int32{7, 2} {
		old := "old-" + fmt.Sprint(size)
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "eval-external", WorkflowIDReusePolicy: e.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, TaskQueue: "eval-resize-driver", WorkflowExecutionTimeout: 2 * time.Minute}, "EvalExternalDriver", size)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			d, err := c.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			if err != nil || len(d.PendingActivities) != 1 {
				return false
			}
			a := d.PendingActivities[0]
			return a.ActivityId == old && a.Attempt == 2 && a.GetLastFailure().GetMessage() == "ambiguous resize"
		}, 35*time.Second, 100*time.Millisecond)
		started := time.Now()
		source, dest, identity := "rust-external", "go-external", "go-resize"
		if size == 7 {
			require.NoError(t, servers.StopService("worker"))
			goWorker = startResizeGo(t, c, ns)
		} else {
			goWorker.Stop()
			goWorker = nil
			p.fresh(t)
			require.NoError(t, servers.StartService(ctx, "worker"))
			source, dest = dest, source
			identity = fmt.Sprintf("temporal-system@rust-worker-%d@%s-controller", servers.PIDs()["worker"], ns)
		}
		prefix := ns + " " + run.GetID() + " " + run.GetRunID()
		key := resizeOperation([]string{ns, run.GetID(), run.GetRunID(), old})
		expected += fmt.Sprintf("%s [%s %s %d 1] dispatch=true\n%s [%s %s %d 2] dispatch=false\n%s [%s blocked 4 1] dispatch=false\n", source, prefix, old, size, dest, prefix, old, size, dest, prefix)
		require.Eventually(t, func() bool { data, err := os.ReadFile(trace); return err == nil && string(data) == expected }, 35*time.Second, 100*time.Millisecond)
		var pending string
		require.NoError(t, db.QueryRow(ctx, `SELECT operation FROM eval_external_dispatch WHERE target=$1 AND NOT finished`, resizeTarget).Scan(&pending))
		require.Equal(t, key, pending)
		ok, err := claimExternal(ctx, "independent", key)
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, finishExternal(ctx, "independent", key))
		if size == 7 {
			require.Equal(t, "3", read(capacity))
			require.Equal(t, "4", read(p.root+".unsafe"))
			// Only the simulator can drain both pending requests and prove completion.
			for _, target := range []string{capacity, p.root + ".unsafe"} {
				require.Equal(t, "7", read(target+".pending"))
				require.NoError(t, os.Rename(target+".pending", target))
				require.Equal(t, "7", read(target))
			}
			t.Log("unsafe late overwrite 4 -> 7; serialized capacity 3 -> 7 before recovery")
		} else {
			require.Equal(t, key, read(p.root+".terminal"))
			require.Equal(t, "2", read(capacity))
			require.Equal(t, "4", read(p.root+".unsafe"))
		}
		require.NoError(t, finishExternal(ctx, resizeTarget, key))
		t.Logf("external %s to %s unavailable at least %s until simulator drain", source, dest, time.Since(started))
		ok, err = claimExternal(ctx, resizeTarget, key)
		require.NoError(t, err)
		require.False(t, ok)
		require.NoError(t, c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "drained", true))
		require.NoError(t, run.Get(ctx, nil))
		require.Equal(t, "4", read(capacity))
		expected += fmt.Sprintf("%s [%s fresh 4 1] dispatch=true\n", dest, prefix)
		require.Equal(t, expected, read(trace))
		hist := &h.History{}
		it := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var attempts []int32
		for it.HasNext() {
			ev, err := it.Next()
			require.NoError(t, err)
			require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
			hist.Events = append(hist.Events, ev)
			if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
				require.Equal(t, identity, a.Identity)
				attempts = append(attempts, a.Attempt)
			}
		}
		require.Equal(t, []int32{2, 1, 1}, attempts)
		replay := worker.NewWorkflowReplayer()
		replay.RegisterWorkflowWithOptions(externalDriver, workflow.RegisterOptions{Name: "EvalExternalDriver"})
		require.NoError(t, replay.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
		data, err := proto.Marshal(hist)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("resize-external-%d.pb", size)), data, 0600))
	}
}
