package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go.temporal.io/sdk/activity"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/stretchr/testify/require"
	e "go.temporal.io/api/enums/v1"
	h "go.temporal.io/api/history/v1"
	wc "go.temporal.io/auto-scaled-workers/wci/client"
	controller "go.temporal.io/auto-scaled-workers/wci/workflow"
	cp "go.temporal.io/auto-scaled-workers/wci/workflow/compute_provider"
	"go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
)

// Absolute desired size is the only write. Status reads belong to the test observer.
func (p *launchProvider) resize(c net.Conn, owner, size string) error {
	path := p.root + ".capacity"
	current, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if owner == "status" {
		_, err = fmt.Fprintln(c, string(current))
		return err
	}
	if !(owner == "newer" && size == "4") && !((owner == "go-set" || owner == "rust-set") && (size == "7" || size == "2")) {
		return errors.New("unexpected resize")
	}
	changed := string(current) != size
	if changed {
		if err = os.WriteFile(path+".tmp", []byte(size), 0600); err != nil {
			return err
		}
		if err = os.Rename(path+".tmp", path); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(filepath.Join(os.Getenv("RESULTS"), "resize.tsv"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = fmt.Fprintf(f, "%s\t%s\t%t\n", owner, size, changed); err != nil {
		return err
	}
	// Lose the original reply only. A newer writer and the stale retry
	// both receive normal acknowledgements, even if the retry changed state.
	if changed && owner != "newer" && string(current) != "4" {
		return nil
	}
	_, err = fmt.Fprintln(c, "ok")
	return err
}

// The single loopback provider serializes requests. Capacity and committed
// receipts move together in one rename, even when the reply is lost.
func (p *launchProvider) guardResize(c net.Conn, owner, frame string) error {
	path := p.root + ".guard"
	state := struct {
		Size     string
		Receipts map[string]string
	}{Receipts: make(map[string]string)}
	data, err := os.ReadFile(path)
	if err == nil {
		if err = json.Unmarshal(data, &state); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if owner == "guard-status" {
		_, err = fmt.Fprintln(c, state.Size)
		return err
	}
	before := state.Size
	result := "commit"
	var fields []string
	if owner == "guard-newer" && frame == "4" {
		state.Size = frame
	} else {
		raw, err := hex.DecodeString(frame)
		if err != nil || json.Unmarshal(raw, &fields) != nil || len(fields) != 6 || fields[0] == "" || (fields[1] != "eval-resize" && fields[1] != "eval-resize-newer") || fields[2] == "" || fields[3] == "" || (fields[4] != "7" && fields[4] != "2" && fields[4] != "4") {
			return errors.New("invalid guarded resize")
		}
		key, _ := json.Marshal(fields[:4])
		// Inject loss before the receipt lookup or any mutation.
		if fields[3] == "miss-"+fields[4] && fields[5] == "1" {
			result = "dropped"
		} else if size, ok := state.Receipts[string(key)]; ok {
			if size != fields[4] {
				return errors.New("conflicting receipt")
			}
			result = "duplicate"
		} else {
			state.Receipts[string(key)] = fields[4]
			state.Size = fields[4]
		}
	}
	if result == "commit" {
		data, err = json.Marshal(state)
		if err != nil {
			return err
		}
		if err = os.WriteFile(path+".tmp", data, 0600); err != nil {
			return err
		}
		if err = os.Rename(path+".tmp", path); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(filepath.Join(os.Getenv("RESULTS"), "resize-guard.tsv"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = fmt.Fprintf(f, "%s\t%v\t%s\t%s\t%s\n", owner, fields, before, state.Size, result); err != nil {
		return err
	}
	// Fault selection only. Neither attempt nor the label controls deduplication.
	if result == "dropped" || (len(fields) == 6 && fields[3] == fields[4] && fields[5] == "1") {
		return nil
	}
	_, err = fmt.Fprintln(c, "ok")
	return err
}

// Every Worker request repeats the original allocation using its real activity
// identity. The simulated write independently locks and checks the target again.
func (p *launchProvider) revisionResize(c net.Conn, owner, frame string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if owner == "revision-status" {
		db, err := resizeDB(ctx)
		if err != nil {
			return err
		}
		defer db.Close(ctx)
		var capacity string
		if err = db.QueryRow(ctx, `SELECT capacity FROM eval_resize_targets WHERE target=$1`, resizeTarget).Scan(&capacity); err != nil {
			return err
		}
		_, err = fmt.Fprintln(c, capacity)
		return err
	}
	raw, err := hex.DecodeString(frame)
	var fields []string
	if err != nil || json.Unmarshal(raw, &fields) != nil || len(fields) != 7 || fields[0] == "" || fields[2] == "" || fields[3] == "" {
		return errors.New("invalid fenced request")
	}
	key := resizeOperation(fields)
	allocated, err := resizeTransaction(ctx, resizeTarget, key, fields[4], nil)
	if err != nil {
		return err
	}
	if !allocated.Existing || fmt.Sprint(allocated.Revision) != fields[6] {
		return errors.New("worker failed to recover original revision")
	}
	a, err := resizeTransaction(ctx, resizeTarget, key, fields[4], fields)
	if err != nil {
		return err
	}
	return recordRevision(c, owner, fields, a)
}
func recordRevision(c net.Conn, owner string, fields []string, a resizeAllocation) error {
	f, err := os.OpenFile(filepath.Join(os.Getenv("RESULTS"), revisionName()+".tsv"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = fmt.Fprintf(f, "%d %s %v %s %s %s\n", a.Current, owner, fields, a.Before, a.After, a.Result); err != nil {
		return err
	}
	reply := "ok"
	if a.Result == "rejected" {
		reply = "stale revision"
	}
	if a.Result == "lost-reply" || a.Result == "dropped" || owner == "reserve" {
		return nil
	}
	_, err = fmt.Fprintln(c, reply)
	return err
}

type fixtureSet string

func (f fixtureSet) LaunchStrategy() cp.LaunchStrategy { return cp.LaunchStrategyWorkerSet }
func (f fixtureSet) ValidateConfig(context.Context, cp.RequestContext, cp.ComputeProviderConfig) error {
	return errors.ErrUnsupported
}
func (f fixtureSet) InvokeWorker(context.Context, cp.RequestContext, cp.ComputeProviderConfig) error {
	return errors.ErrUnsupported
}
func (f fixtureSet) UpdateWorkerSetSize(ctx context.Context, rc cp.RequestContext, cfg cp.ComputeProviderConfig, size int32) error {
	if cfg["service"] != "fixture" || rc.DeploymentName != "demo" {
		return errors.New("bad scope")
	}
	request := fmt.Sprintf("go-set %d", size)
	if cfg["receipts"] == "enabled" {
		info := activity.GetInfo(ctx)
		fields := []string{info.WorkflowNamespace, info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID, fmt.Sprint(size), fmt.Sprint(info.Attempt)}
		verb := "go-guard "
		if cfg["external"] == "enabled" {
			verb = "go-external "
		}
		if rev, ok := cfg["revision"].(string); ok {
			fields = append(fields, rev)
			verb = "go-revision "
		}
		raw, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		request = verb + hex.EncodeToString(raw)
	}
	reply, err := setRequest(string(f), request)
	if errors.Is(err, io.EOF) {
		return errors.New("ambiguous resize")
	}
	if err != nil {
		return err
	}
	if reply == "dispatch blocked\n" {
		return errors.New("dispatch blocked")
	}
	if reply == "stale revision\n" {
		return errors.New("stale revision")
	}
	if reply != "ok\n" {
		return errors.New("unexpected response")
	}
	return nil
}
func setRequest(endpoint, request string) (string, error) {
	c, err := net.DialTimeout("tcp4", endpoint, 3*time.Second)
	if err != nil {
		return "", err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err = fmt.Fprintln(c, request); err != nil {
		return "", err
	}
	return bufio.NewReader(c).ReadString('\n')
}
func resizeDriver(ctx workflow.Context, stale bool) error {
	writer := workflow.GetInfo(ctx).WorkflowType.Name == "EvalResizeWriter"
	guard := writer || workflow.GetInfo(ctx).WorkflowType.Name == "EvalReceiptDriver"
	config := map[string]string{"service": "fixture"}
	if guard {
		config["receipts"] = "enabled"
	}
	cfg, err := sdk.PreferProtoDataConverter.ToPayload(config)
	if err != nil {
		return err
	}
	sizes := []int32{7, 2}
	if writer {
		sizes = []int32{4}
	}
	for _, size := range sizes {
		if stale && !guard && size == 2 {
			var proceed bool
			workflow.GetSignalChannel(ctx, "observed").Receive(ctx, &proceed)
		}
		opts := workflow.ActivityOptions{ActivityID: fmt.Sprint(size), TaskQueue: "eval-cleanup-controller", StartToCloseTimeout: 15 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 2, InitialInterval: 12 * time.Second}}
		if writer {
			opts.ActivityID = "write"
		} else if guard && !stale {
			opts.ActivityID = "miss-" + fmt.Sprint(size)
		}
		req := controller.UpdateWorkerSetSizeActivityRequest{RequestContext: controller.RequestContext{DeploymentName: "demo"}, ComputeConfig: &iface.ComputeProviderSpec{ProviderType: "eval-set", Config: cfg}, UpdatedSize: size}
		if err = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), "UpdateWorkerSetSize", &req).Get(ctx, nil); err != nil {
			return err
		}
		if guard && !writer {
			if !stale {
				var proceed bool
				workflow.GetSignalChannel(ctx, "observed").Receive(ctx, &proceed)
			}
			opts.ActivityID = "later-" + fmt.Sprint(size)
			if err = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), "UpdateWorkerSetSize", &req).Get(ctx, nil); err != nil {
				return err
			}
		}
	}
	return nil
}
func receiptDriver(ctx workflow.Context, stale bool) error { return resizeDriver(ctx, stale) }
func resizeWriter(ctx workflow.Context, stale bool) error  { return resizeDriver(ctx, stale) }

// Each signal records an already reserved revision before dispatch. Activity
// retries reuse the recorded config without issuing another reservation.
func revisionDriver(ctx workflow.Context, writer bool) error {
	execute := func(id string, size int32) error {
		var rev string
		workflow.GetSignalChannel(ctx, "revision").Receive(ctx, &rev)
		cfg, err := sdk.PreferProtoDataConverter.ToPayload(map[string]string{"service": "fixture", "receipts": "enabled", "revision": rev})
		if err != nil {
			return err
		}
		opts := workflow.ActivityOptions{ActivityID: id, TaskQueue: "eval-cleanup-controller", StartToCloseTimeout: 15 * time.Second, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 2, InitialInterval: 12 * time.Second}}
		req := controller.UpdateWorkerSetSizeActivityRequest{RequestContext: controller.RequestContext{DeploymentName: "demo"}, ComputeConfig: &iface.ComputeProviderSpec{ProviderType: "eval-set", Config: cfg}, UpdatedSize: size}
		return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), "UpdateWorkerSetSize", &req).Get(ctx, nil)
	}
	if writer {
		return execute("write", 4)
	}
	for _, size := range []int32{7, 2} {
		err := execute("miss-"+fmt.Sprint(size), size)
		var failure *temporal.ApplicationError
		if !errors.As(err, &failure) || failure.Type() != "UpdateWorkerSetSizeFailed" || failure.Message() != "stale revision" {
			return errors.New("expected stale revision failure")
		}
		if err = execute("later-"+fmt.Sprint(size), size); err != nil {
			return err
		}
	}
	return nil
}
func checkResize(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, ns string, p *launchProvider) {
	driver := worker.New(c, "eval-resize-driver", worker.Options{LocalActivityWorkerOnly: true})
	opts := workflow.RegisterOptions{Name: "EvalResizeDriver"}
	driver.RegisterWorkflowWithOptions(resizeDriver, opts)
	guardOpts := workflow.RegisterOptions{Name: "EvalReceiptDriver"}
	driver.RegisterWorkflowWithOptions(receiptDriver, guardOpts)
	driver.RegisterWorkflowWithOptions(resizeWriter, workflow.RegisterOptions{Name: "EvalResizeWriter"})
	revOpts := workflow.RegisterOptions{Name: "EvalRevisionDriver"}
	driver.RegisterWorkflowWithOptions(revisionDriver, revOpts)
	driver.RegisterWorkflowWithOptions(externalDriver, workflow.RegisterOptions{Name: "EvalExternalDriver"})
	require.NoError(t, driver.Start())
	defer driver.Stop()
	cp.RegisterComputeProvider("eval-set", func(context.Context, *dynamicconfig.Collection) (cp.ComputeProvider, error) {
		return fixtureSet(p.endpoint), nil
	})
	for _, stale := range []bool{false, true} {
		resizeCase(t, ctx, c, servers, ns, p, opts, stale)
	}
	resizeCase(t, ctx, c, servers, ns, p, guardOpts, true)
	resizeCase(t, ctx, c, servers, ns, p, guardOpts, false)
	setupResizeAllocator(t, ctx)
	resizeCase(t, ctx, c, servers, ns, p, revOpts, false)
	checkExternal(t, ctx, c, servers, ns, p)
	t.Setenv("RESIZE_PG_ROOT", t.TempDir())
	defer resizeCluster(t, "cleanup")
	resizeCluster(t, "init")
	setupResizeAllocator(t, ctx)
	resizeCase(t, ctx, c, servers, ns, p, revOpts, false)
}

func resizeCase(t *testing.T, ctx context.Context, c client.Client, servers *cluster.Cluster, ns string, p *launchProvider, opts workflow.RegisterOptions, stale bool) {
	name := "resize"
	if stale {
		name = "resize-stale"
	}
	fenced := opts.Name == "EvalRevisionDriver"
	guard := fenced || opts.Name == "EvalReceiptDriver"
	read, write := "status fixture", "newer 4"
	if guard {
		name = "resize-guard"
		read, write = "guard-status fixture", "guard-newer 4"
	}
	unseen := guard && !stale
	tracePath := filepath.Join(os.Getenv("RESULTS"), "resize-guard.tsv")
	var prior []byte
	if unseen {
		name = "resize-unseen"
		var err error
		prior, err = os.ReadFile(tracePath)
		require.NoError(t, err)
	}
	reserve := func(r client.WorkflowRun, size, id string) {
		key := resizeOperation([]string{ns, r.GetID(), r.GetRunID(), id})
		expected := map[string]string{"miss-7": "1", "miss-2": "4"}[id]
		if expected != "" {
			restartAllocator(t, key, size, expected)
		}
		a, err := resizeTransaction(ctx, resizeTarget, key, size, nil)
		require.NoError(t, err)
		require.Equal(t, expected != "", a.Existing)
		a.Result = "reserve-" + size
		require.NoError(t, recordRevision(nil, "reserve", nil, a))
		require.NoError(t, c.SignalWorkflow(ctx, r.GetID(), r.GetRunID(), "revision", fmt.Sprint(a.Revision)))
	}
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "eval-resize", WorkflowIDReusePolicy: e.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, TaskQueue: "eval-resize-driver", WorkflowExecutionTimeout: 2 * time.Minute}, opts.Name, stale)
	require.NoError(t, err)
	if fenced {
		name = revisionName()
		read = "revision-status fixture"
		reserve(run, "7", "miss-7")
	}
	status := func(size string) {
		reply, err := setRequest(p.endpoint, read)
		require.NoError(t, err)
		require.Equal(t, size+"\n", reply)
	}
	var writers []string
	interleave := func(size string) {
		if !unseen {
			return
		}
		writeFour := func() {
			writerName := "EvalResizeWriter"
			if fenced {
				writerName = opts.Name
			}
			other, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "eval-resize-newer", WorkflowIDReusePolicy: e.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, TaskQueue: "eval-resize-driver", WorkflowExecutionTimeout: time.Minute}, writerName, fenced)
			require.NoError(t, err)
			if fenced {
				reserve(other, "4", "write")
			}
			require.NoError(t, other.Get(ctx, nil))
			status("4")
			writers = append(writers, ns+" "+other.GetID()+" "+other.GetRunID())
			hist := &h.History{}
			it := c.GetWorkflowHistory(ctx, other.GetID(), other.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for it.HasNext() {
				ev, err := it.Next()
				require.NoError(t, err)
				require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
				hist.Events = append(hist.Events, ev)
			}
			replay := worker.NewWorkflowReplayer()
			if fenced {
				replay.RegisterWorkflowWithOptions(revisionDriver, opts)
			} else {
				replay.RegisterWorkflowWithOptions(resizeWriter, workflow.RegisterOptions{Name: "EvalResizeWriter"})
			}
			require.NoError(t, replay.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
			data, err := proto.Marshal(hist)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("%s-writer-%d.pb", map[bool]string{true: revisionName(), false: "resize"}[fenced], len(writers))), data, 0600))
		}
		writeFour()
		if fenced {
			require.Eventually(t, func() bool {
				d, err := c.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				return err == nil && len(d.PendingActivities) == 0
			}, 35*time.Second, 200*time.Millisecond)
			status("4")
			reserve(run, size, "later-"+size)
			if size == "7" {
				require.Eventually(t, func() bool { reply, err := setRequest(p.endpoint, read); return err == nil && reply == "7\n" }, 20*time.Second, 200*time.Millisecond)
				reserve(run, "2", "miss-2")
			}
			return
		}
		require.Eventually(t, func() bool { reply, err := setRequest(p.endpoint, read); return err == nil && reply == size+"\n" }, 35*time.Second, 200*time.Millisecond)
		writeFour()
		require.NoError(t, c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "observed", true))
	}
	wait := func(size string) {
		id := size
		if unseen {
			id = "miss-" + size
		}
		require.Eventually(t, func() bool {
			d, err := c.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			if err != nil || len(d.PendingActivities) != 1 {
				return false
			}
			a := d.PendingActivities[0]
			return a.ActivityId == id && a.Attempt == 2 && a.GetLastFailure().GetApplicationFailureInfo().GetType() == "UpdateWorkerSetSizeFailed" && a.GetLastFailure().GetMessage() == "ambiguous resize"
		}, 40*time.Second, 100*time.Millisecond)
		if fenced && resizeFailover() {
			status(size)
		} else if unseen {
			if size == "7" {
				status("2")
			} else {
				status("7")
			}
		} else {
			status(size)
		}
	}
	newer := func() {
		if !stale {
			return
		}
		reply, err := setRequest(p.endpoint, write)
		require.NoError(t, err)
		require.Equal(t, "ok\n", reply)
		status("4")
	}
	wait("7")
	require.NoError(t, servers.StopService("worker"))
	if fenced && resizeFailover() {
		resizeCluster(t, "promote")
		status("7")
	}
	newer()
	w := startResizeGo(t, c, ns)
	func() {
		defer w.Stop()
		interleave("7")
		if stale && !guard {
			// Hold the next schedule until we independently observe the first retry.
			require.Eventually(t, func() bool {
				reply, err := setRequest(p.endpoint, read)
				return err == nil && reply == "7\n"
			}, 35*time.Second, 200*time.Millisecond)
			require.NoError(t, c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "observed", true))
		}
		wait("2")
	}()
	if fenced && resizeFailover() {
		resizeCluster(t, "promote")
		status("2")
	}
	newer()
	p.fresh(t)
	require.NoError(t, servers.StartService(ctx, "worker"))
	interleave("2")
	require.NoError(t, run.Get(ctx, nil))
	status("2")
	trace, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "resize.tsv"))
	require.NoError(t, err)
	expected := "rust-set\t7\ttrue\ngo-set\t7\tfalse\ngo-set\t2\ttrue\nrust-set\t2\tfalse\n"
	if stale || unseen {
		expected += "rust-set\t7\ttrue\nnewer\t4\ttrue\ngo-set\t7\ttrue\ngo-set\t2\ttrue\nnewer\t4\ttrue\nrust-set\t2\ttrue\n"
	}
	require.Equal(t, expected, string(trace))
	if guard {
		got, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "resize-guard.tsv"))
		require.NoError(t, err)
		prefix := ns + " " + run.GetID() + " " + run.GetRunID()
		if fenced {
			require.Len(t, writers, 2)
			require.Equal(t, prior, got)
			data, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), revisionName()+".tsv"))
			require.NoError(t, err)
			wantTrace := fmt.Sprintf(`1 reserve [] 2 2 reserve-7
1 rust-revision [%[1]s miss-7 7 1 1] 2 2 dropped
2 reserve [] 2 2 reserve-4
2 go-revision [%[2]s write 4 1 2] 2 4 commit
2 go-revision [%[1]s miss-7 7 2 1] 4 4 rejected
3 reserve [] 4 4 reserve-7
3 go-revision [%[1]s later-7 7 1 3] 4 7 commit
4 reserve [] 7 7 reserve-2
4 go-revision [%[1]s miss-2 2 1 4] 7 7 dropped
5 reserve [] 7 7 reserve-4
5 rust-revision [%[3]s write 4 1 5] 7 4 commit
5 rust-revision [%[1]s miss-2 2 2 4] 4 4 rejected
6 reserve [] 4 4 reserve-2
6 rust-revision [%[1]s later-2 2 1 6] 4 2 commit
`, prefix, writers[0], writers[1])
			if resizeFailover() {
				wantTrace = fmt.Sprintf(`1 reserve [] 2 2 reserve-7
1 rust-revision [%[1]s miss-7 7 1 1] 2 7 lost-reply
2 reserve [] 7 7 reserve-4
2 go-revision [%[2]s write 4 1 2] 7 4 commit
2 go-revision [%[1]s miss-7 7 2 1] 4 4 rejected
3 reserve [] 4 4 reserve-7
3 go-revision [%[1]s later-7 7 1 3] 4 7 commit
4 reserve [] 7 7 reserve-2
4 go-revision [%[1]s miss-2 2 1 4] 7 2 lost-reply
5 reserve [] 2 2 reserve-4
5 rust-revision [%[3]s write 4 1 5] 2 4 commit
5 rust-revision [%[1]s miss-2 2 2 4] 4 4 rejected
6 reserve [] 4 4 reserve-2
6 rust-revision [%[1]s later-2 2 1 6] 4 2 commit
`, prefix, writers[0], writers[1])
			}
			require.Equal(t, wantTrace, string(data))
		} else if unseen {
			require.Len(t, writers, 4)
			require.Equal(t, string(prior)+fmt.Sprintf(`rust-guard	[%[1]s miss-7 7 1]	2	2	dropped
go-guard	[%[2]s write 4 1]	2	4	commit
go-guard	[%[1]s miss-7 7 2]	4	7	commit
go-guard	[%[3]s write 4 1]	7	4	commit
go-guard	[%[1]s later-7 7 1]	4	7	commit
go-guard	[%[1]s miss-2 2 1]	7	7	dropped
rust-guard	[%[4]s write 4 1]	7	4	commit
rust-guard	[%[1]s miss-2 2 2]	4	2	commit
rust-guard	[%[5]s write 4 1]	2	4	commit
rust-guard	[%[1]s later-2 2 1]	4	2	commit
`, prefix, writers[0], writers[1], writers[2], writers[3]), string(got))
		} else {
			require.Equal(t, fmt.Sprintf(`rust-guard	[%[1]s 7 7 1]		7	commit
guard-newer	[]	7	4	commit
go-guard	[%[1]s 7 7 2]	4	4	duplicate
go-guard	[%[1]s later-7 7 1]	4	7	commit
go-guard	[%[1]s 2 2 1]	7	2	commit
guard-newer	[]	2	4	commit
rust-guard	[%[1]s 2 2 2]	4	4	duplicate
rust-guard	[%[1]s later-2 2 1]	4	2	commit
`, prefix), string(got))
		}
	}
	hist := &h.History{}
	it := c.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, e.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var owners []string
	for it.HasNext() {
		ev, err := it.Next()
		require.NoError(t, err)
		hist.Events = append(hist.Events, ev)
		require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
		if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
			if guard && len(owners)%2 == 1 {
				require.EqualValues(t, 1, a.Attempt)
				require.Nil(t, a.LastFailure)
			} else {
				require.EqualValues(t, 2, a.Attempt)
				require.Equal(t, "UpdateWorkerSetSizeFailed", a.GetLastFailure().GetApplicationFailureInfo().GetType())
				require.False(t, a.GetLastFailure().GetApplicationFailureInfo().GetNonRetryable())
			}
			owners = append(owners, a.Identity)
		}
	}
	rustOwner := fmt.Sprintf("temporal-system@rust-worker-%d@%s-controller", servers.PIDs()["worker"], ns)
	want := []string{"go-resize", rustOwner}
	if guard {
		want = []string{"go-resize", "go-resize", rustOwner, rustOwner}
	}
	require.Equal(t, want, owners)
	data, err := proto.Marshal(hist)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), name+".pb"), data, 0600))
	replay := worker.NewWorkflowReplayer()
	if fenced {
		replay.RegisterWorkflowWithOptions(revisionDriver, opts)
	} else if guard {
		replay.RegisterWorkflowWithOptions(receiptDriver, opts)
	} else {
		replay.RegisterWorkflowWithOptions(resizeDriver, opts)
	}
	require.NoError(t, replay.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), hist))
	if fenced {
		t.Logf("revision resize owners=%v rejected=1,4 retained=4,4 later=7,2 replay=passed", owners)
		return
	}
	if unseen {
		t.Logf("unseen resize owners=%v stale=7,2 later=7,2 writerRuns=4 replay=passed", owners)
		return
	}
	if guard {
		t.Logf("guarded resize owners=%v retained=4,4 later=7,2 replay=passed", owners)
		return
	}
	if stale {
		t.Logf("stale resize owners=%v observed=7,4,7,2,4,2 replay=passed", owners)
		return
	}
	t.Logf("verified resize owners=%v observed=7,2,2 requests=4 changes=2 replay=passed", owners)
}

func startResizeGo(t *testing.T, c client.Client, ns string) worker.Worker {
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{wc.WorkerControllerEnabledComputeProviders.Key(): []string{"eval-set"}}, log.NewNoopLogger())
	entry := namespace.NewLocalNamespaceForTest(&persistence.NamespaceInfo{Name: ns}, nil, "active")
	acts := controller.NewActivities(entry, dc, nil, nil)
	w := worker.New(c, "eval-cleanup-controller", worker.Options{Identity: "go-resize", DisableWorkflowWorker: true})
	w.RegisterActivity(acts.UpdateWorkerSetSize)
	require.NoError(t, w.Start())
	return w
}
