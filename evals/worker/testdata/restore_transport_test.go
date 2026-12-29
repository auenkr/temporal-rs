package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/ringpop-go/hashring"
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	replication "go.temporal.io/api/replication/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	admin "go.temporal.io/server/api/adminservice/v1"
	restore "go.temporal.io/server/service/worker/restorenamespace"
	"google.golang.org/protobuf/types/known/durationpb"
)

type restoreRingHost string

func (h restoreRingHost) GetAddress() string          { return string(h) }
func (h restoreRingHost) Identity() string            { return string(h) }
func (h restoreRingHost) Label(string) (string, bool) { return "", false }

// Match pinned Go's serviceResolver with default replica points and worker count.
func restoreOwnerFor(id string, port int) string {
	ring := hashring.New(farm.Fingerprint32, 100)
	ring.AddMembers(restoreRingHost("127.0.0.1:7239"), restoreRingHost(fmt.Sprintf("127.0.0.1:%d", port)))
	return ring.LookupN(id, 1)[0]
}

// Only the scoped restore owner changes. Bootstrap Workers keep namespace replication live.
func TestRestoreTransport(t *testing.T) {
	const target = "evals-restore-target"
	const control = "evals-restore-control"
	ring := os.Getenv("RESTORE_CASE") == "ring"
	require.Contains(t, []string{"transport", "ring"}, os.Getenv("RESTORE_CASE"))
	for key, want := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "EVALS_SCENARIO": "restore_live"} {
		require.Equal(t, want, os.Getenv(key), key)
	}
	side := os.Getenv("RESTORE_PATH")
	require.Contains(t, []string{"go", "rust"}, side)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	dir := os.Getenv("RESULTS")
	require.True(t, filepath.IsAbs(dir))
	must(os.MkdirAll(filepath.Join(dir, "namespace-logs"), 0755))
	a, b := &restoreCluster{name: "active"}, &restoreCluster{name: "standby"}
	defer a.close()
	defer b.close()
	streamEpoch := time.Now()
	must(a.startWithPeers(ctx, 0, "go"))
	must(b.startWithPeers(ctx, 1000, "go"))
	for _, pair := range [][2]*restoreCluster{{a, b}, {b, a}} {
		_, err := pair[0].operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{FrontendAddress: pair[1].address, EnableRemoteClusterConnection: true, EnableReplication: true})
		must(err)
	}
	must(awaitRestore(ctx, "global registered", func(ctx context.Context) error {
		_, err := a.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: target, IsGlobalNamespace: true, ActiveClusterName: a.name, Clusters: []*replication.ClusterReplicationConfig{{ClusterName: a.name}, {ClusterName: b.name}}, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		return err
	}))
	must(b.waitState(ctx, target, enums.NAMESPACE_STATE_REGISTERED, ""))
	// Namespace replication can finish before the History streams are open.
	must(waitForReplicationAcks(ctx, b.name, streamEpoch, time.Time{}))
	_, err := a.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: control, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	must(err)
	dial := func(ns string) client.Client {
		cl, err := client.DialContext(ctx, client.Options{HostPort: a.address, Namespace: ns})
		must(err)
		return cl
	}
	scoped := dial(control)
	defer scoped.Close()
	dest := dial(target)
	defer dest.Close()
	sys := dial("temporal-system")
	defer sys.Close()
	runs := map[string]string{}
	for i := range 3 {
		r, err := dest.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: fmt.Sprintf("transport-%d", i), TaskQueue: "unpolled"}, "target")
		must(err)
		runs[r.GetRunID()] = r.GetID()
	}
	desc, err := a.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: target})
	must(err)
	id := desc.NamespaceInfo.Id
	for _, c := range []*restoreCluster{a, b} {
		db, err := pgx.Connect(ctx, "host=127.0.0.1 port=5432 user=temporal password=temporal sslmode=disable dbname=global_"+c.name)
		must(err)
		defer db.Close(ctx)
		must(awaitRestore(ctx, c.name+" replicated SQL executions", func(ctx context.Context) error {
			for rid, wid := range runs {
				var n int
				if err := db.QueryRow(ctx, "SELECT count(*) FROM executions WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2 AND run_id=uuid_send($3::text::uuid)", id, wid, rid).Scan(&n); err != nil {
					return err
				}
				if n != 1 {
					return fmt.Errorf("missing %s %s", wid, rid)
				}
			}
			return nil
		}))
	}
	require.Eventually(t, func() bool {
		count, err := dest.CountWorkflow(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: target})
		return err == nil && count.Count == 3
	}, 30*time.Second, 200*time.Millisecond)
	_, err = a.operator.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: target})
	must(err)
	get := &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: target}}
	before, err := admin.NewAdminServiceClient(a.conn).GetNamespace(ctx, get)
	must(err)
	require.Equal(t, enums.NAMESPACE_RESTORE_STATE_RUNNING, before.RestoreInfo.State)
	job := restore.RestoreJobInput{NamespaceID: id, RestoreID: before.RestoreInfo.RestoreId, RestoreVersion: before.ConfigVersion}
	pending := func() {
		h := sys.GetWorkflowHistory(ctx, restore.WorkflowID(id, job.RestoreID), "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		e, err := h.Next()
		must(err)
		var got restore.RestoreJobInput
		must(converter.GetDefaultDataConverter().FromPayloads(e.GetWorkflowExecutionStartedEventAttributes().Input, &got))
		require.Equal(t, job, got)
		e, err = h.Next()
		must(err)
		require.NotNil(t, e.GetWorkflowTaskScheduledEventAttributes())
		require.False(t, h.HasNext())
	}
	pending()
	must(os.WriteFile(filepath.Join(dir, "target.id"), []byte(id), 0600))
	a.env = append(a.env, "WORKER_GRPC_PORT=9239", "WORKER_MEMBERSHIP_PORT=8939", "GITHUB_ACTIONS=true", "RESTORE_DIR="+dir, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+control)
	var ringEvidence string
	if ring {
		require.Equal(t, "rust", side)
		const previous = "cfc74345-164e-48a2-b5dc-0716377ce845"
		oldOwner := restoreOwnerFor(previous, 9239)
		t.Logf("52592925705 control=%s pinned Go owner=%s", previous, oldOwner)
		ns, err := a.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: control})
		must(err)
		key := ns.NamespaceInfo.Id
		for port := 9239; port < 9439; port++ {
			address := fmt.Sprintf("127.0.0.1:%d", port)
			if restoreOwnerFor(key, port) == address {
				a.env = append(a.env, fmt.Sprintf("WORKER_GRPC_PORT=%d", port))
				ringEvidence = fmt.Sprintf("RESTORE_RING previous=%s control=%s local=%s count=1 allocation=1", oldOwner, key, address)
				break
			}
		}
		require.NotEmpty(t, ringEvidence)
		t.Logf("expected %s", ringEvidence)
	} else if side == "rust" {
		// The bootstrap Go host serves replication but never polls the control queue.
		a.env = append(a.env, "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1")
	}
	owner, err := a.launch(ctx, os.Getenv(strings.ToUpper(side)+"_SERVER"), "scoped-"+side, "worker")
	must(err)
	defer stopRestoreServer(owner)
	identity := fmt.Sprintf("restore-go-%d@%s", owner.Process.Pid, control)
	if side == "rust" {
		host, err := os.Hostname()
		must(err)
		identity = "temporal-system@" + host
		if ring {
			identity = fmt.Sprintf("temporal-system@rust-global-%d@%s", owner.Process.Pid, control)
		}
		_, err = verifiedExecutable(owner.Process.Pid, side)
		must(err)
		for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
			require.Eventually(t, func() bool {
				r, err := scoped.WorkflowService().DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: control, TaskQueue: &tq.TaskQueue{Name: "default-worker-tq"}, TaskQueueType: kind})
				return err == nil && len(r.Pollers) == 1 && r.Pollers[0].Identity == identity
			}, 40*time.Second, 200*time.Millisecond, kind)
			t.Logf("scoped poller pid=%d kind=%s identity=%s", owner.Process.Pid, kind, identity)
		}
	}
	if ring {
		log, err := os.ReadFile(filepath.Join(dir, "namespace-logs", "active-scoped-rust.log"))
		must(err)
		require.Contains(t, string(log), ringEvidence)
		require.Contains(t, string(log), "127.0.0.1:7239")
		t.Logf("confirmed Rust %s", ringEvidence)
	}
	run, err := scoped.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "restore-transport", TaskQueue: "default-worker-tq", WorkflowExecutionTimeout: 90 * time.Second}, restore.WorkflowName, job)
	must(err)
	var result restore.RefreshStats
	must(run.Get(ctx, &result))
	require.False(t, result.RefreshStartTime.IsZero())
	require.Equal(t, restore.RefreshStats{TotalEstimate: 3, ProcessedCount: 3, RefreshStartTime: result.RefreshStartTime}, result)
	h := scoped.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var activities []string
	started, completed := 0, 0
	for h.HasNext() {
		e, err := h.Next()
		must(err)
		require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
		if x := e.GetWorkflowTaskCompletedEventAttributes(); x != nil {
			require.Equal(t, identity, x.Identity)
		}
		if x := e.GetActivityTaskScheduledEventAttributes(); x != nil {
			activities = append(activities, x.ActivityType.Name)
		}
		if x := e.GetActivityTaskStartedEventAttributes(); x != nil {
			require.Equal(t, identity, x.Identity)
			require.Equal(t, int32(1), x.Attempt)
			started++
		}
		if e.GetActivityTaskCompletedEventAttributes() != nil {
			completed++
		}
	}
	require.Equal(t, []string{restore.RefreshExecutionsActivityName, restore.CompleteRestoreActivityName}, activities)
	require.Equal(t, 2, started)
	require.Equal(t, 2, completed)
	pending()
	for _, c := range []*restoreCluster{a, b} {
		must(awaitRestore(ctx, c.name+" completed", func(ctx context.Context) error {
			ns, err := admin.NewAdminServiceClient(c.conn).GetNamespace(ctx, get)
			if err != nil {
				return err
			}
			if ns.Info.Id != id || ns.GetRestoreInfo().GetRestoreId() != job.RestoreID || ns.GetRestoreInfo().GetState() != enums.NAMESPACE_RESTORE_STATE_COMPLETED || ns.RestoreInfo.CloseTime == nil || ns.ConfigVersion <= job.RestoreVersion {
				return fmt.Errorf("unexpected restore %v", ns)
			}
			return nil
		}))
		data, err := os.ReadFile(filepath.Join(dir, "namespace-logs", c.name+"-go.log"))
		must(err)
		var got, want []string
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "RESTORE_RECEIVED ") {
				got = append(got, line)
			}
		}
		for rid, wid := range runs {
			want = append(want, fmt.Sprintf("RESTORE_RECEIVED %s %s %s %d", id, wid, rid, job.RestoreVersion))
		}
		require.ElementsMatch(t, want, got)
		t.Logf("owner=%s receiver=%s pid=%d restore=%s deliveries=%v", identity, c.name, c.frontend.Process.Pid, job.RestoreID, got)
	}
}
