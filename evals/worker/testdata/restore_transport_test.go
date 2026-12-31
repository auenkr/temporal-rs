package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/ringpop-go/hashring"
	command "go.temporal.io/api/command/v1"
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	replication "go.temporal.io/api/replication/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	admin "go.temporal.io/server/api/adminservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	restore "go.temporal.io/server/service/worker/restorenamespace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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

// Select addresses where both scoped hosts outrank the replication-only host.
func transferPorts(t *testing.T, key string) (int, int) {
	t.Helper()
	first := 0
	for port := 9239; port < 9739; port++ {
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		if restoreOwnerFor(key, port) != addr {
			continue
		}
		if first == 0 {
			first = port
			continue
		}
		r := hashring.New(farm.Fingerprint32, 100)
		r.AddMembers(restoreRingHost("127.0.0.1:7239"), restoreRingHost(fmt.Sprintf("127.0.0.1:%d", first)), restoreRingHost(addr))
		owners := r.LookupN(key, 3)
		require.Equal(t, "127.0.0.1:7239", owners[2])
		t.Logf("pinned Go control=%s order=%v", key, owners)
		if owners[0] == addr {
			return port, first
		}
		return first, port
	}
	t.Fatal("no eligible Worker pair")
	return 0, 0
}

func transferRestore(t *testing.T, ctx context.Context, a *restoreCluster, owner *exec.Cmd, initial, port int, key, id, runID string) (string, int64, time.Time) {
	t.Helper()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	dir := os.Getenv("RESULTS")
	const token = "evals-restore-target.token"
	db, err := pgx.Connect(ctx, "host=127.0.0.1 port=5432 user=temporal password=temporal sslmode=disable dbname=global_active")
	must(err)
	defer db.Close(ctx)
	const where = " FROM activity_info_maps WHERE run_id=uuid_send($1::text::uuid)"
	var schedule int64
	var hb restore.RefreshHeartbeat
	var raw []byte
	require.Eventually(t, func() bool {
		blocked, err := os.ReadFile(filepath.Join(dir, token))
		if err != nil || len(blocked) == 0 || db.QueryRow(ctx, "SELECT schedule_id,data"+where, runID).Scan(&schedule, &raw) != nil {
			return false
		}
		var info persistence.ActivityInfo
		return proto.Unmarshal(raw, &info) == nil && info.Attempt == 1 && info.StartedIdentity == id && info.LastHeartbeatUpdateTime != nil &&
			converter.GetDefaultDataConverter().FromPayloads(info.LastHeartbeatDetails, &hb) == nil && string(blocked) == string(hb.PageToken)
	}, 90*time.Second, 250*time.Millisecond)
	require.False(t, hb.ListingDone)
	require.False(t, hb.RefreshStartTime.IsZero())
	require.Equal(t, restore.RefreshStats{TotalEstimate: 3, ProcessedCount: 1, RefreshStartTime: hb.RefreshStartTime}, hb.RefreshStats)
	must(os.WriteFile(filepath.Join(dir, "attempt-one.pb"), raw, 0600))
	t.Logf("owner=%s SQL schedule=%d checkpoint=1/3 token=%d bytes", id, schedule, len(hb.PageToken))
	nextDir := filepath.Join(dir, "successor")
	must(os.Mkdir(nextDir, 0700))
	side, successor := os.Getenv("RESTORE_PATH"), "rust"
	if os.Getenv("RESTORE_MIXED") == "true" {
		if side == "rust" {
			successor = "go"
		}
		data, err := os.ReadFile(filepath.Join(dir, "target.id"))
		must(err)
		must(os.WriteFile(filepath.Join(nextDir, "target.id"), data, 0600))
	}
	a.env = append(a.env, fmt.Sprintf("WORKER_GRPC_PORT=%d", port), "WORKER_MEMBERSHIP_PORT=8938", "RESTORE_DIR="+nextDir)
	next, err := a.launch(ctx, os.Getenv(strings.ToUpper(successor)+"_SERVER"), "scoped-next", "worker")
	must(err)
	a.peers = append(a.peers, next)
	_, err = verifiedExecutable(next.Process.Pid, successor)
	must(err)
	require.NotEqual(t, owner.Process.Pid, next.Process.Pid)
	wait := func(label string, localPort int, hosts, allocation int) {
		want := fmt.Sprintf("TRANSFER control=%s local=127.0.0.1:%d members=%d count=1 allocation=%d", key, localPort, hosts, allocation)
		require.Eventually(t, func() bool {
			data, err := os.ReadFile(filepath.Join(dir, "namespace-logs", "active-scoped-"+label+".log"))
			return err == nil && strings.Contains(string(data), want)
		}, 75*time.Second, 250*time.Millisecond, want)
		t.Log(want)
	}
	wait("next", port, 3, 0)
	wait(side, initial, 3, 1)
	must(owner.Process.Kill())
	require.Error(t, owner.Wait())
	wait("next", port, 2, 1)
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(filepath.Join(nextDir, token))
		return err == nil && string(data) == string(hb.PageToken)
	}, 100*time.Second, 250*time.Millisecond)
	nextID := fmt.Sprintf("temporal-system@%s-global-%d@evals-restore-control", successor, next.Process.Pid)
	t.Logf("successor=%s resumed exact token", nextID)
	must(os.WriteFile(filepath.Join(nextDir, "evals-restore-target.release"), nil, 0600))
	return nextID, schedule, hb.RefreshStartTime
}

// Replace the scoped process only after the second checkpoint survives rejoin.
// A fresh directory prevents the successor from observing either prior release.
func replaceRejoinedWorker(t *testing.T, ctx context.Context, a *restoreCluster, owner *exec.Cmd, identity, runID, targetID string) (string, int64) {
	t.Helper()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	dir := os.Getenv("RESULTS")
	db, err := pgx.Connect(ctx, "host=127.0.0.1 port=5432 user=temporal password=temporal sslmode=disable dbname=global_active")
	must(err)
	defer db.Close(ctx)
	var schedule int64
	var raw []byte
	must(db.QueryRow(ctx, "SELECT schedule_id,data FROM activity_info_maps WHERE run_id=uuid_send($1::text::uuid)", runID).Scan(&schedule, &raw))
	var info persistence.ActivityInfo
	var hb restore.RefreshHeartbeat
	must(proto.Unmarshal(raw, &info))
	require.Equal(t, identity, info.StartedIdentity)
	require.Equal(t, int32(1), info.Attempt)
	must(converter.GetDefaultDataConverter().FromPayloads(info.LastHeartbeatDetails, &hb))
	token, err := os.ReadFile(filepath.Join(dir, "evals-restore-target.second.token"))
	must(err)
	require.NotEmpty(t, token)
	require.Equal(t, token, hb.PageToken)
	require.False(t, hb.ListingDone)
	require.Equal(t, restore.RefreshStats{TotalEstimate: 3, ProcessedCount: 2, RefreshStartTime: hb.RefreshStartTime}, hb.RefreshStats)
	nextID, nextDir := replaceScopedOwner(t, ctx, a, owner, targetID)
	require.Eventually(t, func() bool {
		got, err := os.ReadFile(filepath.Join(nextDir, "evals-restore-target.token"))
		return err == nil && string(got) == string(token)
	}, 110*time.Second, 250*time.Millisecond)
	t.Logf("replaced %s successor=%s resumed schedule=%d exact token=%d bytes", identity, nextID, schedule, len(token))
	must(os.WriteFile(filepath.Join(nextDir, "evals-restore-target.release"), nil, 0600))
	return nextID, schedule
}

func replaceScopedOwner(t *testing.T, ctx context.Context, a *restoreCluster, owner *exec.Cmd, targetID string) (string, string) {
	t.Helper()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	dir := os.Getenv("RESULTS")
	must(owner.Process.Kill())
	require.Error(t, owner.Wait())
	nextDir := filepath.Join(dir, "successor")
	must(os.Mkdir(nextDir, 0700))
	a.env = append(a.env, "WORKER_GRPC_PORT=9240", "WORKER_MEMBERSHIP_PORT=8938", "RESTORE_DIR="+nextDir)
	side := "rust"
	if os.Getenv("RESTORE_PATH") == "rust" || os.Getenv("RESTORE_PATH") == "go-go" {
		side = "go"
		must(os.WriteFile(filepath.Join(nextDir, "target.id"), []byte(targetID), 0600))
	} else {
		a.env = append(a.env, "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1", "TEMPORAL_WORKER_RESTORE_EVAL_TARGET=evals-restore-target", "TEMPORAL_WORKER_RESTORE_EVAL_DISCOVER_PEERS=true")
	}
	next, err := a.launch(ctx, os.Getenv(strings.ToUpper(side)+"_SERVER"), "scoped-next", "worker")
	must(err)
	a.peers = append(a.peers, next)
	require.NotEqual(t, owner.Process.Pid, next.Process.Pid)
	_, err = verifiedExecutable(next.Process.Pid, side)
	must(err)
	nextID := fmt.Sprintf("restore-go-%d@evals-restore-control", next.Process.Pid)
	if side == "rust" {
		host, err := os.Hostname()
		must(err)
		nextID = "temporal-system@" + host
	}
	t.Logf("killed pid=%d successor=%s pid=%d", owner.Process.Pid, nextID, next.Process.Pid)
	return nextID, nextDir
}

// Retire all HTTP/2 connections along with the old address, including cached clients.
func restoreRelay(t *testing.T, destination string) (string, context.CancelFunc) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	context.AfterFunc(ctx, func() { listener.Close() })
	go func() {
		for {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer in.Close()
				out, err := (&net.Dialer{}).DialContext(ctx, "tcp", destination)
				if err != nil {
					return
				}
				defer out.Close()
				stop := context.AfterFunc(ctx, func() { in.Close(); out.Close() })
				defer stop()
				go func() { io.Copy(out, in); out.Close() }()
				io.Copy(in, out)
			}()
		}
	}()
	return listener.Addr().String(), cancel
}

func cycleReplica(t *testing.T, ctx context.Context, a, b *restoreCluster, job restore.RestoreJobInput) {
	const target = "evals-restore-target"
	_, err := a.operator.RemoveRemoteCluster(ctx, &op.RemoveRemoteClusterRequest{ClusterName: b.name})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, target)
	t.Logf("referenced peer removal refused: %v", err)
	clusters := []*replication.ClusterReplicationConfig{{ClusterName: a.name}, {ClusterName: b.name}}
	sizes := []int{1, 2}
	if os.Getenv("RESTORE_EXCLUDE") == "true" {
		sizes = sizes[:1]
	}
	for _, n := range sizes {
		_, err := a.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: target, ReplicationConfig: &replication.NamespaceReplicationConfig{Clusters: clusters[:n]}})
		require.NoError(t, err)
		for _, c := range []*restoreCluster{a, b} {
			require.Eventually(t, func() bool {
				ns, err := admin.NewAdminServiceClient(c.conn).GetNamespace(ctx, &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: target}})
				return err == nil && ns.Info.Id == job.NamespaceID && ns.GetRestoreInfo().GetRestoreId() == job.RestoreID && ns.RestoreInfo.State == enums.NAMESPACE_RESTORE_STATE_RUNNING && len(ns.ReplicationConfig.Clusters) == n && ns.ReplicationConfig.ActiveClusterName == a.name
			}, 30*time.Second, 250*time.Millisecond)
		}
		t.Logf("running restore %s replicated membership count=%d", job.RestoreID, n)
	}
}

// Stop only the standby Frontend. Keep the same Worker, History stores and activity attempt.
func outageRestore(t *testing.T, ctx context.Context, a, b *restoreCluster, side, owner, runID string, job restore.RestoreJobInput, runs map[string]string, retire context.CancelFunc, held string, replace func(int64) (string, string)) time.Time {
	t.Helper()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	dir := os.Getenv("RESULTS")
	logs := func(name string) string {
		data, err := os.ReadFile(filepath.Join(dir, "namespace-logs", name+".log"))
		must(err)
		return string(data)
	}
	db, err := pgx.Connect(ctx, "host=127.0.0.1 port=5432 user=temporal password=temporal sslmode=disable dbname=global_active")
	must(err)
	defer db.Close(ctx)
	var raw []byte
	var schedule int64
	var info persistence.ActivityInfo
	var hb restore.RefreshHeartbeat
	read := func() bool {
		if db.QueryRow(ctx, "SELECT schedule_id,data FROM activity_info_maps WHERE run_id=uuid_send($1::text::uuid)", runID).Scan(&schedule, &raw) != nil {
			return false
		}
		hb = restore.RefreshHeartbeat{}
		return proto.Unmarshal(raw, &info) == nil && info.LastHeartbeatUpdateTime != nil && converter.GetDefaultDataConverter().FromPayloads(info.LastHeartbeatDetails, &hb) == nil
	}
	barrierDir := dir
	attempt := int32(1)
	activeReceipts := 1
	var lagStart time.Time
	var lagSchedule int64
	if held != "" {
		require.Equal(t, int64(1), job.RestoreVersion)
		var retries []string
		require.Eventually(t, func() bool {
			retries = nil
			for _, line := range strings.Split(logs("active-scoped-"+side), "\n") {
				if strings.HasPrefix(line, "RESTORE_RETRY ") {
					retries = append(retries, line)
				}
			}
			return len(retries) >= 2
		}, 100*time.Second, 250*time.Millisecond)
		fields := strings.Fields(retries[0])
		require.Len(t, fields, 4)
		rid := fields[3]
		require.Contains(t, runs, rid)
		for _, line := range retries {
			require.Equal(t, "RESTORE_RETRY standby "+job.NamespaceID+" "+rid, line)
		}
		since := time.Now()
		require.Eventually(t, func() bool {
			return read() && info.LastHeartbeatUpdateTime.AsTime().After(since) && !hb.RefreshStartTime.IsZero()
		}, 75*time.Second, 250*time.Millisecond)
		lagStart, lagSchedule = hb.RefreshStartTime, schedule
		require.Equal(t, owner, info.StartedIdentity)
		require.Equal(t, int32(1), info.Attempt)
		require.Empty(t, hb.PageToken)
		require.False(t, hb.ListingDone)
		require.Equal(t, restore.RefreshStats{TotalEstimate: 3, RefreshStartTime: lagStart}, hb.RefreshStats)
		must(os.WriteFile(filepath.Join(dir, "lag.pb"), raw, 0600))
		must(os.WriteFile(filepath.Join(dir, "lag-run"), []byte(rid), 0600))
		ns, err := admin.NewAdminServiceClient(b.conn).GetNamespace(ctx, &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: "evals-restore-target"}})
		must(err)
		require.Equal(t, job.NamespaceID, ns.Info.Id)
		require.Equal(t, job.RestoreVersion, ns.ConfigVersion)
		require.Equal(t, job.RestoreID, ns.GetRestoreInfo().GetRestoreId())
		require.Contains(t, logs("standby-peers"), "RESTORE_LAG "+job.NamespaceID+" 0 1")
		require.Equal(t, 1, strings.Count(logs("active-go"), "RESTORE_RECEIVED "))
		require.Contains(t, logs("active-go"), "RESTORE_RECEIVED "+job.NamespaceID+" "+runs[rid]+" "+rid+" 1")
		require.NotContains(t, logs("standby-go"), "RESTORE_RECEIVED ")
		require.GreaterOrEqual(t, strings.Count(logs("standby-go"), "RESTORE_REJECT "+rid+" "), 2)
		t.Logf("held standby v0 schedule=%d checkpoint=0/3 retries=%d run=%s", schedule, len(retries), rid)
		if replace != nil {
			owner, barrierDir = replace(schedule)
			attempt = 2
			activeReceipts = 2
			retry := "RESTORE_RETRY standby " + job.NamespaceID + " " + rid
			require.Eventually(t, func() bool {
				return strings.Count(logs("active-scoped-next"), retry) >= 2
			}, 120*time.Second, 250*time.Millisecond)
			afterRetry := time.Now()
			require.Eventually(t, func() bool {
				return read() && info.Attempt == attempt && info.StartedIdentity == owner && info.LastHeartbeatUpdateTime.AsTime().After(afterRetry)
			}, 75*time.Second, 250*time.Millisecond)
			require.Equal(t, lagSchedule, schedule)
			require.Empty(t, hb.PageToken)
			require.False(t, hb.ListingDone)
			require.Equal(t, restore.RefreshStats{TotalEstimate: 3, RefreshStartTime: lagStart}, hb.RefreshStats)
			must(os.WriteFile(filepath.Join(dir, "lag-successor.pb"), raw, 0600))
			receipt := "RESTORE_RECEIVED " + job.NamespaceID + " " + runs[rid] + " " + rid + " 1"
			require.Equal(t, 2, strings.Count(logs("active-go"), receipt))
			require.Equal(t, 2, strings.Count(logs("active-go"), "RESTORE_RECEIVED "))
			require.NotContains(t, logs("standby-go"), "RESTORE_RECEIVED ")
			t.Logf("successor=%s schedule=%d attempt=2 checkpoint=0/3 active replay=%s", owner, schedule, receipt)
		}
		must(os.Remove(held))
	}
	require.Eventually(t, func() bool {
		token, err := os.ReadFile(filepath.Join(barrierDir, "evals-restore-target.token"))
		return err == nil && len(token) > 0 && read() && string(token) == string(hb.PageToken)
	}, 90*time.Second, 250*time.Millisecond)
	require.Equal(t, owner, info.StartedIdentity)
	require.Equal(t, attempt, info.Attempt)
	require.False(t, hb.ListingDone)
	require.False(t, hb.RefreshStartTime.IsZero())
	require.Equal(t, restore.RefreshStats{TotalEstimate: 3, ProcessedCount: 1, RefreshStartTime: hb.RefreshStartTime}, hb.RefreshStats)
	saved, sid := hb, schedule
	must(os.WriteFile(filepath.Join(dir, "before-outage.pb"), raw, 0600))
	require.Equal(t, activeReceipts, strings.Count(logs("active-go"), "RESTORE_RECEIVED "))
	require.Equal(t, 1, strings.Count(logs("standby-go"), "RESTORE_RECEIVED "))
	if held != "" {
		require.Equal(t, lagStart, saved.RefreshStartTime)
		require.Equal(t, lagSchedule, sid)
		t.Logf("standby caught up schedule=%d checkpoint=1/3 token=%d bytes", sid, len(hb.PageToken))
		must(os.WriteFile(filepath.Join(barrierDir, "evals-restore-target.release"), nil, 0600))
		return lagStart
	}
	if os.Getenv("RESTORE_EXCLUDE") == "true" {
		var first string
		for _, line := range strings.Split(logs("standby-go"), "\n") {
			if strings.HasPrefix(line, "RESTORE_RECEIVED ") {
				first = line
			}
		}
		require.NotEmpty(t, first)
		require.Contains(t, logs("active-go"), first)
		must(os.WriteFile(filepath.Join(dir, "first-receipt"), []byte(first), 0600))
		cycleReplica(t, ctx, a, b, job)
		removed := time.Now()
		require.Eventually(t, func() bool {
			return read() && info.LastHeartbeatUpdateTime.AsTime().After(removed)
		}, 75*time.Second, 250*time.Millisecond)
		require.Equal(t, saved, hb)
		require.Equal(t, sid, schedule)
		require.Equal(t, owner, info.StartedIdentity)
		require.Equal(t, int32(1), info.Attempt)
		must(os.WriteFile(filepath.Join(dir, "excluded.pb"), raw, 0600))
		t.Logf("excluded standby still live pid=%d checkpoint=1/3 schedule=%d owner=%s token=%d bytes first=%s", b.frontend.Process.Pid, sid, owner, len(hb.PageToken), first)
		base := filepath.Join(dir, "evals-restore-target")
		if os.Getenv("RESTORE_MIDJOIN") != "true" {
			must(os.WriteFile(base+".release", nil, 0600))
			return saved.RefreshStartTime
		}
		// The blocked call already captured its release path. Arm the next page first.
		must(os.WriteFile(base+".midjoin", nil, 0600))
		must(os.WriteFile(base+".release", nil, 0600))
		require.Eventually(t, func() bool {
			token, err := os.ReadFile(base + ".second.token")
			return err == nil && len(token) > 0 && read() && string(token) == string(hb.PageToken)
		}, 75*time.Second, 250*time.Millisecond)
		require.NotEqual(t, saved.PageToken, hb.PageToken)
		require.False(t, hb.ListingDone)
		require.Equal(t, restore.RefreshStats{TotalEstimate: 3, ProcessedCount: 2, RefreshStartTime: saved.RefreshStartTime}, hb.RefreshStats)
		second := hb
		checkSecond := func() {
			t.Helper()
			require.Equal(t, second, hb)
			require.Equal(t, sid, schedule)
			require.Equal(t, owner, info.StartedIdentity)
			require.Equal(t, int32(1), info.Attempt)
			require.Equal(t, 2, strings.Count(logs("active-go"), "RESTORE_RECEIVED "))
			require.Equal(t, 1, strings.Count(logs("standby-go"), "RESTORE_REQUEST "))
		}
		checkSecond()
		must(os.WriteFile(filepath.Join(dir, "second.pb"), raw, 0600))
		var missed string
		for _, line := range strings.Split(logs("active-go"), "\n") {
			if strings.HasPrefix(line, "RESTORE_RECEIVED ") && line != first {
				missed = line
			}
		}
		require.NotEmpty(t, missed)
		must(os.WriteFile(filepath.Join(dir, "missed-receipt"), []byte(missed), 0600))
		const target = "evals-restore-target"
		clusters := []*replication.ClusterReplicationConfig{{ClusterName: a.name}, {ClusterName: b.name}}
		_, err = a.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: target, ReplicationConfig: &replication.NamespaceReplicationConfig{Clusters: clusters}})
		must(err)
		for _, c := range []*restoreCluster{a, b} {
			require.Eventually(t, func() bool {
				ns, err := admin.NewAdminServiceClient(c.conn).GetNamespace(ctx, &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: target}})
				return err == nil && ns.Info.Id == job.NamespaceID && ns.ConfigVersion == job.RestoreVersion+2 && ns.GetRestoreInfo().GetRestoreId() == job.RestoreID && ns.RestoreInfo.State == enums.NAMESPACE_RESTORE_STATE_RUNNING && len(ns.ReplicationConfig.Clusters) == 2
			}, 30*time.Second, 250*time.Millisecond)
		}
		joined := time.Now()
		require.Eventually(t, func() bool {
			return read() && info.LastHeartbeatUpdateTime.AsTime().After(joined)
		}, 75*time.Second, 250*time.Millisecond)
		checkSecond()
		must(os.WriteFile(filepath.Join(dir, "rejoined.pb"), raw, 0600))
		t.Logf("rejoined while running checkpoint=2/3 schedule=%d token=%d bytes excluded=%s", schedule, len(hb.PageToken), missed)
		if os.Getenv("RESTORE_MIDTAKEOVER") != "true" {
			must(os.WriteFile(base+".second.release", nil, 0600))
		}
		return saved.RefreshStartTime
	}
	old := b.frontend.Process.Pid
	if retire != nil {
		cycleReplica(t, ctx, a, b, job)
		retire()
	} else {
		must(b.frontend.Process.Kill())
		require.Error(t, b.frontend.Wait())
		b.frontend = nil
	}
	must(os.WriteFile(filepath.Join(dir, "evals-restore-target.release"), nil, 0600))
	// Require two failed application-level refresh attempts to the same peer.
	var failed []string
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(filepath.Join(dir, "namespace-logs", "active-scoped-"+side+".log"))
		if err != nil {
			return false
		}
		failed = nil
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "RESTORE_RETRY ") {
				failed = append(failed, line)
			}
		}
		return len(failed) >= 2
	}, 100*time.Second, 250*time.Millisecond)
	fields := strings.Fields(failed[0])
	require.Len(t, fields, 4)
	require.Equal(t, "standby", fields[1])
	require.Equal(t, job.NamespaceID, fields[2])
	rid := fields[3]
	require.Contains(t, runs, rid)
	for _, line := range failed {
		require.Equal(t, failed[0], line)
	}
	// Observe a fresh persisted heartbeat while retries continue, not just the old row.
	since := time.Now()
	require.Eventually(t, func() bool {
		return read() && info.LastHeartbeatUpdateTime.AsTime().After(since)
	}, 75*time.Second, 250*time.Millisecond)
	require.Equal(t, sid, schedule)
	require.Equal(t, owner, info.StartedIdentity)
	require.Equal(t, int32(1), info.Attempt)
	require.Equal(t, saved, hb)
	must(os.WriteFile(filepath.Join(dir, "during-outage.pb"), raw, 0600))
	receipt := fmt.Sprintf("RESTORE_RECEIVED %s %s %s %d", job.NamespaceID, runs[rid], rid, job.RestoreVersion)
	require.Contains(t, logs("active-go"), receipt)
	require.NotContains(t, logs("standby-go"), receipt)
	require.Equal(t, 2, strings.Count(logs("active-go"), "RESTORE_RECEIVED "))
	ns, err := admin.NewAdminServiceClient(a.conn).GetNamespace(ctx, &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: "evals-restore-target"}})
	must(err)
	require.Equal(t, job.RestoreID, ns.RestoreInfo.RestoreId)
	require.Equal(t, enums.NAMESPACE_RESTORE_STATE_RUNNING, ns.RestoreInfo.State)
	t.Logf("standby pid=%d route down owner=%s schedule=%d checkpoint=1/3 token=%d bytes fresh heartbeat, repeated %s", old, owner, sid, len(hb.PageToken), failed[0])
	if retire != nil {
		_, err = a.operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{FrontendAddress: b.address, EnableRemoteClusterConnection: true, EnableReplication: true})
		must(err)
		t.Logf("rotated standby to %s pid=%d", b.address, old)
		return saved.RefreshStartTime
	}
	b.frontend, err = b.launch(ctx, os.Getenv("GO_SERVER"), "recovered", "frontend")
	must(err)
	require.NotEqual(t, old, b.frontend.Process.Pid)
	must(b.ready(ctx))
	t.Logf("standby recovered pid=%d", b.frontend.Process.Pid)
	return saved.RefreshStartTime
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
	effects := os.Getenv("RESTORE_EFFECTS") == "true"
	side := os.Getenv("RESTORE_PATH")
	if side == "go-go" {
		require.True(t, effects)
		side = "go"
	}
	require.Contains(t, []string{"go", "rust"}, side)
	limit := 6 * time.Minute
	if os.Getenv("RESTORE_ACK") == "true" {
		limit = 9 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	dir := os.Getenv("RESULTS")
	require.True(t, filepath.IsAbs(dir))
	must(os.MkdirAll(filepath.Join(dir, "namespace-logs"), 0755))
	a, b := &restoreCluster{name: "active"}, &restoreCluster{name: "standby"}
	defer a.close()
	defer b.close()
	streamEpoch := time.Now()
	mode := "go"
	if os.Getenv("RESTORE_RUST_MATCHING_FIRST") == "true" {
		require.Contains(t, []string{"go", "rust"}, os.Getenv("RESTORE_MATCHING_NEXT"))
		mode = "matching"
	}
	must(a.startWithPeers(ctx, 0, mode))
	must(b.startWithPeers(ctx, 1000, "go"))
	discover := os.Getenv("RESTORE_DISCOVER_PEERS") == "true"
	var owner *exec.Cmd
	var originalID string
	clusters := []*replication.ClusterReplicationConfig{{ClusterName: a.name}, {ClusterName: b.name}}
	if discover {
		require.False(t, ring)
		_, err := a.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: control, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		must(err)
		_, err = a.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: target, IsGlobalNamespace: true, ActiveClusterName: a.name, Clusters: clusters[:1], WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		must(err)
		initial, err := a.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: target})
		must(err)
		require.True(t, initial.IsGlobalNamespace)
		originalID = initial.NamespaceInfo.Id
		a.env = append(a.env, "WORKER_GRPC_PORT=9239", "WORKER_MEMBERSHIP_PORT=8939", "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+control)
		const single = "TEMPORAL_WORKER_RESTORE_EVAL_TARGET=" + target
		const flag = "TEMPORAL_WORKER_RESTORE_EVAL_DISCOVER_PEERS=true"
		if side == "rust" {
			for _, settings := range [][]string{
				{flag},
				{flag, single, "TEMPORAL_WORKER_RESTORE_EVAL_PEER=standby"},
				{flag, "TEMPORAL_WORKER_RESTORE_EVAL_TARGETS=" + target},
				{single, "TEMPORAL_WORKER_RESTORE_EVAL_DISCOVER_PEERS=*"},
			} {
				attempt, stop := context.WithTimeout(ctx, 20*time.Second)
				cmd := exec.CommandContext(attempt, os.Getenv("RUST_SERVER"), "--config-file", a.config, "--allow-no-auth", "start", "--service", "worker")
				cmd.Env = append(append([]string{}, a.env...), settings...)
				out, err := cmd.CombinedOutput()
				require.NoError(t, attempt.Err())
				stop()
				require.Error(t, err)
				require.Contains(t, string(out), flag+" requires only")
				t.Logf("rejected %v", settings)
			}
			a.env = append(a.env, single, flag, "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1")
		} else {
			must(os.WriteFile(filepath.Join(dir, "target.id"), []byte(originalID), 0600))
			a.env = append(a.env, "GITHUB_ACTIONS=true", "RESTORE_DIR="+dir)
		}
		owner, err = a.launch(ctx, os.Getenv(strings.ToUpper(side)+"_SERVER"), "scoped-"+side, "worker")
		must(err)
		defer stopRestoreServer(owner)
		_, err = verifiedExecutable(owner.Process.Pid, side)
		must(err)
		want := fmt.Sprintf("restore-go-%d@%s", owner.Process.Pid, control)
		if side == "rust" {
			host, err := os.Hostname()
			must(err)
			want = "temporal-system@" + host
		}
		for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
			require.Eventually(t, func() bool {
				r, err := a.workflow.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: control, TaskQueue: &tq.TaskQueue{Name: "default-worker-tq"}, TaskQueueType: kind})
				return err == nil && len(r.Pollers) == 1 && r.Pollers[0].Identity == want
			}, 40*time.Second, 200*time.Millisecond)
		}
		known, err := a.operator.ListClusters(ctx, &op.ListClustersRequest{})
		must(err)
		require.Len(t, known.Clusters, 1)
		initial, err = a.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: target})
		must(err)
		require.Len(t, initial.ReplicationConfig.Clusters, 1)
		require.Equal(t, a.name, initial.ReplicationConfig.Clusters[0].ClusterName)
		t.Logf("before remote registration pid=%d owner=%s target=%s only active known", owner.Process.Pid, want, originalID)
	}
	var retire context.CancelFunc
	for _, pair := range [][2]*restoreCluster{{a, b}, {b, a}} {
		address := pair[1].address
		if pair[0] == a && os.Getenv("RESTORE_ROTATE") == "true" {
			address, retire = restoreRelay(t, address)
			t.Logf("initial standby route %s", address)
		}
		_, err := pair[0].operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{FrontendAddress: address, EnableRemoteClusterConnection: true, EnableReplication: true})
		must(err)
	}
	must(awaitRestore(ctx, "global registered", func(ctx context.Context) error {
		if discover {
			_, err := a.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: target, ReplicationConfig: &replication.NamespaceReplicationConfig{Clusters: clusters}})
			return err
		}
		_, err := a.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: target, IsGlobalNamespace: true, ActiveClusterName: a.name, Clusters: clusters, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		return err
	}))
	must(b.waitState(ctx, target, enums.NAMESPACE_STATE_REGISTERED, ""))
	// Namespace replication can finish before the History streams are open.
	must(waitForReplicationAcks(ctx, b.name, streamEpoch, time.Time{}))
	if !discover {
		_, err := a.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: control, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		must(err)
	}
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
	var audit, standbyAudit *pgx.Conn
	if effects {
		var err error
		audit, err = pgx.Connect(ctx, "host=127.0.0.1 port=5432 user=temporal password=temporal sslmode=disable dbname=global_active")
		must(err)
		defer audit.Close(ctx)
		installTaskAudit(t, ctx, audit)
		if os.Getenv("RESTORE_DRAIN") == "true" {
			standbyAudit, err = pgx.Connect(ctx, "host=127.0.0.1 port=5432 user=temporal password=temporal sslmode=disable dbname=global_standby")
			must(err)
			defer standbyAudit.Close(ctx)
			installTaskAudit(t, ctx, standbyAudit)
		}
	}
	runs := map[string]string{}
	for i := range 3 {
		r, err := dest.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: fmt.Sprintf("transport-%d", i), TaskQueue: "unpolled"}, "target")
		must(err)
		runs[r.GetRunID()] = r.GetID()
	}
	desc, err := a.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: target})
	must(err)
	id := desc.NamespaceInfo.Id
	if discover {
		require.Equal(t, originalID, id)
		require.Len(t, desc.ReplicationConfig.Clusters, 2)
		t.Logf("after registration pid=%d target=%s replicas=%v", owner.Process.Pid, id, desc.ReplicationConfig.Clusters)
	}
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
	lagTakeover := os.Getenv("RESTORE_LAG_TAKEOVER") == "true"
	if effects {
		_, err = audit.Exec(ctx, "UPDATE restore_phase SET phase='original'")
		must(err)
	}
	if standbyAudit != nil {
		_, err = standbyAudit.Exec(ctx, "UPDATE restore_phase SET phase='original'")
		must(err)
	}
	lag := os.Getenv("RESTORE_LAG") == "true"
	var held string
	if lag {
		held = filepath.Join(dir, "hold-cache")
		must(os.WriteFile(held, []byte(id), 0600))
		require.Eventually(t, func() bool {
			data, err := os.ReadFile(filepath.Join(dir, "namespace-logs", "standby-peers.log"))
			return err == nil && strings.Contains(string(data), "RESTORE_LAG "+id+" 0 0")
		}, 30*time.Second, 250*time.Millisecond)
	}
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
	a.env = append(a.env, "WORKER_GRPC_PORT=9239", "WORKER_MEMBERSHIP_PORT=8939", "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+control)
	startup := os.Getenv("RESTORE_REMOTE_STARTUP") == "true"
	takeover := os.Getenv("RESTORE_MIDTAKEOVER") == "true"
	if takeover {
		// The standby History cache may still be at version zero on the first RPC.
		must(awaitRestore(ctx, "standby running before takeover workload", func(ctx context.Context) error {
			ns, err := admin.NewAdminServiceClient(b.conn).GetNamespace(ctx, get)
			if err != nil {
				return err
			}
			if ns.Info.Id != id || ns.ConfigVersion != job.RestoreVersion || !proto.Equal(ns.RestoreInfo, before.RestoreInfo) {
				return fmt.Errorf("standby version=%d restore=%v", ns.ConfigVersion, ns.RestoreInfo)
			}
			return nil
		}))
		// Allow two configured one-second namespace registry refresh intervals.
		time.Sleep(2 * time.Second)
	}
	midjoin := os.Getenv("RESTORE_MIDJOIN") == "true"
	exclude := os.Getenv("RESTORE_EXCLUDE") == "true"
	outage := os.Getenv("RESTORE_OUTAGE") == "true"
	if outage {
		require.False(t, ring)
		a.env = append(a.env, "GITHUB_ACTIONS=true", "RESTORE_DIR="+dir, "RESTORE_OVERLAP=1")
		if side == "rust" && (retire != nil || exclude || lag) {
			a.env = append(a.env, "TEMPORAL_WORKER_RESTORE_EVAL_TARGET="+target, "TEMPORAL_WORKER_RESTORE_EVAL_DISCOVER_PEERS=true")
		} else if side == "rust" {
			a.env = append(a.env, "TEMPORAL_WORKER_RESTORE_EVAL_TARGET="+target, "TEMPORAL_WORKER_RESTORE_EVAL_PEER=standby")
		} else {
			must(os.WriteFile(filepath.Join(dir, "target.id"), []byte(id), 0600))
		}
	} else if startup && !discover {
		require.Equal(t, "rust", side)
		require.False(t, ring)
		const single = "TEMPORAL_WORKER_RESTORE_EVAL_TARGET=" + target
		const peer = "TEMPORAL_WORKER_RESTORE_EVAL_PEER="
		const named = peer + "standby"
		reject := func(reason string, extra ...string) {
			t.Helper()
			attempt, stop := context.WithTimeout(ctx, 20*time.Second)
			defer stop()
			cmd := exec.CommandContext(attempt, os.Getenv("RUST_SERVER"), "--config-file", a.config, "--allow-no-auth", "start", "--service", "worker")
			cmd.Env = append(append([]string{}, a.env...), extra...)
			out, err := cmd.CombinedOutput()
			require.NoError(t, attempt.Err(), extra)
			require.Error(t, err, extra)
			require.Contains(t, string(out), reason, extra)
			t.Logf("startup rejected %v", extra)
		}
		reject("requires TEMPORAL_WORKER_RESTORE_EVAL_TARGET", named)
		reject("requires TEMPORAL_WORKER_RESTORE_EVAL_TARGET", named, "TEMPORAL_WORKER_RESTORE_EVAL_TARGETS="+target)
		reject("requires TEMPORAL_WORKER_RESTORE_EVAL_TARGET", named, "TEMPORAL_WORKER_RESTORE_EVAL_DISCOVERY_TARGETS="+target)
		reject("mutually exclusive", named, single, "TEMPORAL_WORKER_RESTORE_EVAL_TARGETS="+target)
		reject("registered local targets", single)
		for _, invalid := range []string{"", "*", "standby,other", " standby"} {
			reject("one exact cluster name", single, peer+invalid)
		}
		for _, invalid := range []string{"active", "unknown"} {
			reject("registered global target", single, peer+invalid)
		}
		for _, invalid := range []string{"TEMPORAL_WORKER_NAMESPACE_REPLICATION=true", "TEMPORAL_WORKER_BATCH_NAMESPACE=evals-restore-batch", "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE=temporal-system"} {
			reject("distinct isolated control", single, named, invalid)
		}
		pending()
		a.env = append(a.env, single, named)
	} else if !discover {
		must(os.WriteFile(filepath.Join(dir, "target.id"), []byte(id), 0600))
		a.env = append(a.env, "GITHUB_ACTIONS=true", "RESTORE_DIR="+dir)
	}
	var ringEvidence string
	transfer := os.Getenv("RESTORE_TRANSFER") == "true"
	mixed := os.Getenv("RESTORE_MIXED") == "true"
	if mixed {
		require.True(t, ring && transfer)
	}
	var selected, successor int
	var controlID string
	if ring {
		require.True(t, mixed || side == "rust")
		const previous = "cfc74345-164e-48a2-b5dc-0716377ce845"
		oldOwner := restoreOwnerFor(previous, 9239)
		t.Logf("52592925705 control=%s pinned Go owner=%s", previous, oldOwner)
		ns, err := a.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: control})
		must(err)
		key := ns.NamespaceInfo.Id
		controlID = key
		if mixed {
			a.env = append(a.env, "RESTORE_CONTROL_ID="+key, "RESTORE_OVERLAP=1")
		}
		if transfer {
			selected, successor = transferPorts(t, key)
		}
		for port := 9239; port < 9739; port++ {
			if selected != 0 && port != selected {
				continue
			}
			address := fmt.Sprintf("127.0.0.1:%d", port)
			if restoreOwnerFor(key, port) == address {
				a.env = append(a.env, fmt.Sprintf("WORKER_GRPC_PORT=%d", port))
				ringEvidence = fmt.Sprintf("RESTORE_RING previous=%s control=%s local=%s count=1 allocation=1", oldOwner, key, address)
				if side == "go" {
					ringEvidence = fmt.Sprintf("TRANSFER control=%s local=%s members=2 count=1 allocation=1", key, address)
				}
				break
			}
		}
		require.NotEmpty(t, ringEvidence)
		t.Logf("expected %s", ringEvidence)
	} else if side == "rust" {
		// The bootstrap Go host serves replication but never polls the control queue.
		a.env = append(a.env, "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1")
	}
	if !discover {
		owner, err = a.launch(ctx, os.Getenv(strings.ToUpper(side)+"_SERVER"), "scoped-"+side, "worker")
		must(err)
		defer stopRestoreServer(owner)
	}
	identity := fmt.Sprintf("restore-go-%d@%s", owner.Process.Pid, control)
	if side == "rust" || mixed {
		host, err := os.Hostname()
		must(err)
		identity = "temporal-system@" + host
		if ring {
			identity = fmt.Sprintf("temporal-system@%s-global-%d@%s", side, owner.Process.Pid, control)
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
		log, err := os.ReadFile(filepath.Join(dir, "namespace-logs", "active-scoped-"+side+".log"))
		must(err)
		require.Contains(t, string(log), ringEvidence)
		require.Contains(t, string(log), "127.0.0.1:7239")
		t.Logf("confirmed %s %s", side, ringEvidence)
	}
	timeout := 90 * time.Second
	if outage {
		timeout = 5 * time.Minute
	}
	if transfer {
		require.True(t, ring)
		timeout = 5 * time.Minute
	}
	run, err := scoped.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "restore-transport", TaskQueue: "default-worker-tq", WorkflowExecutionTimeout: timeout}, restore.WorkflowName, job)
	must(err)
	first := identity
	var schedule int64
	var start time.Time
	if transfer {
		identity, schedule, start = transferRestore(t, ctx, a, owner, selected, successor, controlID, first, run.GetRunID())
	} else if outage {
		var replace func(int64) (string, string)
		if lagTakeover {
			require.True(t, lag)
			replace = func(sid int64) (string, string) {
				if effects {
					_, err := audit.Exec(ctx, "UPDATE restore_phase SET phase='successor'")
					must(err)
					if standbyAudit != nil {
						_, err = standbyAudit.Exec(ctx, "UPDATE restore_phase SET phase='successor'")
						must(err)
					}
				}
				schedule = sid
				var nextDir string
				identity, nextDir = replaceScopedOwner(t, ctx, a, owner, id)
				return identity, nextDir
			}
		}
		start = outageRestore(t, ctx, a, b, side, identity, run.GetRunID(), job, runs, retire, held, replace)
		if takeover {
			require.True(t, midjoin && exclude)
			identity, schedule = replaceRejoinedWorker(t, ctx, a, owner, first, run.GetRunID(), id)
		}
	}
	var result restore.RefreshStats
	must(run.Get(ctx, &result))
	if transfer || outage {
		require.Equal(t, start, result.RefreshStartTime)
	}
	require.False(t, result.RefreshStartTime.IsZero())
	require.Equal(t, restore.RefreshStats{TotalEstimate: 3, ProcessedCount: 3, RefreshStartTime: result.RefreshStartTime}, result)
	h := scoped.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var activities []string
	started, completed := 0, 0
	var owners []string
	for h.HasNext() {
		e, err := h.Next()
		must(err)
		require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
		if x := e.GetWorkflowTaskCompletedEventAttributes(); x != nil {
			owners = append(owners, x.Identity)
		}
		if x := e.GetActivityTaskScheduledEventAttributes(); x != nil {
			activities = append(activities, x.ActivityType.Name)
		}
		if x := e.GetActivityTaskStartedEventAttributes(); x != nil {
			require.Equal(t, identity, x.Identity)
			if (transfer || takeover || lagTakeover) && started == 0 {
				require.Equal(t, schedule, x.ScheduledEventId)
				require.Equal(t, int32(2), x.Attempt)
				require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, x.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
			} else {
				require.Equal(t, int32(1), x.Attempt)
			}
			started++
		}
		if e.GetActivityTaskCompletedEventAttributes() != nil {
			completed++
		}
	}
	require.Equal(t, []string{restore.RefreshExecutionsActivityName, restore.CompleteRestoreActivityName}, activities)
	require.Equal(t, 2, started)
	require.Equal(t, 2, completed)
	require.Equal(t, []string{first, identity, identity}, owners)
	checkReceiver := func(c *restoreCluster) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, "namespace-logs", c.name+"-go.log"))
		must(err)
		if outage && !lag && !exclude && retire == nil && c == b {
			recovered, err := os.ReadFile(filepath.Join(dir, "namespace-logs", "standby-recovered.log"))
			must(err)
			require.Equal(t, 2, strings.Count(string(recovered), "RESTORE_RECEIVED "))
			data = append(append(data, '\n'), recovered...)
		}
		var got, want, requests []string
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "RESTORE_REQUEST ") {
				requests = append(requests, strings.Replace(line, "RESTORE_REQUEST ", "RESTORE_RECEIVED ", 1))
			}
			if strings.HasPrefix(line, "RESTORE_RECEIVED ") {
				got = append(got, line)
			}
		}
		for rid, wid := range runs {
			want = append(want, fmt.Sprintf("RESTORE_RECEIVED %s %s %s %d", id, wid, rid, job.RestoreVersion))
		}
		if lag {
			rid, err := os.ReadFile(filepath.Join(dir, "lag-run"))
			must(err)
			require.Contains(t, runs, string(rid))
			first := fmt.Sprintf("RESTORE_RECEIVED %s %s %s 1", id, runs[string(rid)], rid)
			rejected := 0
			for _, line := range strings.Split(string(data), "\n") {
				if strings.HasPrefix(line, "RESTORE_REJECT ") {
					require.Contains(t, line, "RESTORE_REJECT "+string(rid)+" ")
					require.Contains(t, line, "is at config version 0 on this host, below the required 1")
					rejected++
				}
			}
			if c == b {
				require.GreaterOrEqual(t, rejected, 2)
			} else if lagTakeover {
				// Only the uncheckpointed first execution may succeed twice.
				want = append(want, first)
				if rejected > 0 {
					require.Less(t, strings.LastIndex(string(data), "RESTORE_REJECT "), strings.Index(string(data), first))
				}
			} else {
				require.Zero(t, rejected)
			}
			expected := append([]string{}, want...)
			for range rejected {
				expected = append(expected, first)
			}
			require.ElementsMatch(t, expected, requests)
			t.Logf("%s ingress=%d version rejections=%d successful=%d", c.name, len(requests), rejected, len(got))
		}
		if exclude {
			if c == b {
				first, err := os.ReadFile(filepath.Join(dir, "first-receipt"))
				must(err)
				require.Contains(t, want, string(first))
				if midjoin {
					missed, err := os.ReadFile(filepath.Join(dir, "missed-receipt"))
					must(err)
					require.Contains(t, want, string(missed))
					require.NotEqual(t, string(first), string(missed))
					for i, line := range want {
						if line == string(missed) {
							want = append(want[:i], want[i+1:]...)
							break
						}
					}
					require.Len(t, want, 2)
				} else {
					want = []string{string(first)}
				}
			}
			t.Logf("receiver=%s requests=%v", c.name, requests)
			require.ElementsMatch(t, want, requests)
		}
		require.ElementsMatch(t, want, got)
		t.Logf("owner=%s receiver=%s pid=%d restore=%s deliveries=%v", identity, c.name, c.frontend.Process.Pid, job.RestoreID, got)
	}
	pending()
	for _, c := range []*restoreCluster{a, b} {
		must(awaitRestore(ctx, c.name+" final restore state", func(ctx context.Context) error {
			ns, err := admin.NewAdminServiceClient(c.conn).GetNamespace(ctx, get)
			if err != nil {
				return err
			}
			if exclude && !midjoin {
				require.Len(t, ns.ReplicationConfig.Clusters, 1)
				require.Equal(t, a.name, ns.ReplicationConfig.Clusters[0].GetClusterName())
				t.Logf("final %s version=%d restore=%v", c.name, ns.ConfigVersion, ns.RestoreInfo)
				if c == b {
					require.Equal(t, id, ns.Info.Id)
					require.Equal(t, job.RestoreID, ns.GetRestoreInfo().GetRestoreId())
					require.Equal(t, enums.NAMESPACE_RESTORE_STATE_RUNNING, ns.RestoreInfo.State)
					require.Nil(t, ns.RestoreInfo.CloseTime)
					require.Equal(t, job.RestoreVersion+1, ns.ConfigVersion)
					return nil
				}
			}
			if ns.Info.Id != id || ns.GetRestoreInfo().GetRestoreId() != job.RestoreID || ns.GetRestoreInfo().GetState() != enums.NAMESPACE_RESTORE_STATE_COMPLETED || ns.RestoreInfo.CloseTime == nil || ns.ConfigVersion <= job.RestoreVersion {
				return fmt.Errorf("unexpected restore %v", ns)
			}
			return nil
		}))
		checkReceiver(c)
	}
	if !lag && !midjoin && os.Getenv("RESTORE_REJOIN") != "true" {
		return
	}
	require.True(t, exclude || lag)
	db, err := pgx.Connect(ctx, "host=127.0.0.1 port=5432 user=temporal password=temporal sslmode=disable dbname=global_active")
	must(err)
	defer db.Close(ctx)
	checkClosed := func() int64 {
		t.Helper()
		var rows int
		must(db.QueryRow(ctx, "SELECT count(*) FROM activity_info_maps WHERE run_id=uuid_send($1::text::uuid)", run.GetRunID()).Scan(&rows))
		require.Zero(t, rows)
		closed, err := scoped.DescribeWorkflowExecution(ctx, run.GetID(), "")
		must(err)
		info := closed.WorkflowExecutionInfo
		require.Equal(t, run.GetRunID(), info.Execution.RunId)
		require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, info.Status)
		require.Empty(t, closed.PendingActivities)
		require.Positive(t, info.HistoryLength)
		return info.HistoryLength
	}
	length := checkClosed()
	closedNamespace, err := admin.NewAdminServiceClient(a.conn).GetNamespace(ctx, get)
	must(err)
	finalVersion := job.RestoreVersion + 3
	require.Equal(t, enums.NAMESPACE_RESTORE_STATE_COMPLETED, closedNamespace.RestoreInfo.State)
	rejoin := time.Now()
	if lag {
		finalVersion = job.RestoreVersion + 1
		require.Equal(t, finalVersion, closedNamespace.ConfigVersion)
	} else if midjoin {
		require.Equal(t, finalVersion, closedNamespace.ConfigVersion)
	} else {
		require.Equal(t, job.RestoreVersion+2, closedNamespace.ConfigVersion)
		_, err = a.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: target, ReplicationConfig: &replication.NamespaceReplicationConfig{Clusters: clusters}})
		must(err)
	}
	checkReplica := func(ctx context.Context, c *restoreCluster) error {
		ns, err := admin.NewAdminServiceClient(c.conn).GetNamespace(ctx, get)
		if err != nil {
			return err
		}
		if ns.ConfigVersion != finalVersion || !proto.Equal(ns.RestoreInfo, closedNamespace.RestoreInfo) {
			return fmt.Errorf("%s version=%d restore=%v", c.name, ns.ConfigVersion, ns.RestoreInfo)
		}
		require.Equal(t, id, ns.Info.Id)
		require.Equal(t, a.name, ns.ReplicationConfig.ActiveClusterName)
		var names []string
		for _, replica := range ns.ReplicationConfig.Clusters {
			names = append(names, replica.ClusterName)
		}
		require.ElementsMatch(t, []string{a.name, b.name}, names)
		return nil
	}
	for _, c := range []*restoreCluster{a, b} {
		must(awaitRestore(ctx, c.name+" rejoined", func(ctx context.Context) error {
			return checkReplica(ctx, c)
		}))
		t.Logf("%s converged version=%d restore=%v elapsed=%s", c.name, finalVersion, closedNamespace.RestoreInfo, time.Since(rejoin))
	}
	// Keep both receivers and the scoped Worker alive beyond convergence.
	for sample := 0; sample < 3; sample++ {
		if sample > 0 {
			time.Sleep(5 * time.Second)
		}
		require.Equal(t, length, checkClosed())
		pending()
		for _, c := range []*restoreCluster{a, b} {
			must(checkReplica(ctx, c))
			checkReceiver(c)
		}
		t.Logf("sample=%d closed run=%s history=%d SQL activity rows=0 elapsed=%s", sample, run.GetRunID(), length, time.Since(rejoin))
	}
	if effects {
		var cohorts []*taskCohort
		if standbyAudit != nil {
			for _, conn := range []*pgx.Conn{audit, standbyAudit} {
				cohort := captureCohort(t, ctx, conn, id, runs)
				cohorts = append(cohorts, cohort)
				cohort.sample(t, ctx, "before-poll")
				_, err := conn.Exec(ctx, "UPDATE restore_phase SET phase='closing'")
				must(err)
			}
		}
		checkTaskEffects(t, ctx, audit, a, dest, id, runs)
		if standbyAudit != nil {
			observeDrain(t, ctx, cohorts, a, dest, id, runs)
		}
	}
}

// Transactional insert audit retains committed rows even after queue cleanup.
func installTaskAudit(t *testing.T, ctx context.Context, db *pgx.Conn) {
	t.Helper()
	_, err := db.Exec(ctx, `
CREATE TABLE restore_phase(phase text);
INSERT INTO restore_phase VALUES ('seed');
CREATE TABLE restore_audit(seq bigserial, phase text, source text, task_id bigint, data bytea, row_key jsonb);
CREATE FUNCTION observe_restore() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO restore_audit(phase,source,task_id,data,row_key)
    SELECT phase,TG_TABLE_NAME,NEW.task_id,NEW.data,to_jsonb(NEW)-'data'-'data_encoding' FROM restore_phase;
  RETURN NEW;
END $$;`)
	require.NoError(t, err)
	for _, table := range []string{"transfer_tasks", "visibility_tasks", "tasks", "tasks_v2"} {
		_, err := db.Exec(ctx, "CREATE TRIGGER observe_restore AFTER INSERT ON "+table+" FOR EACH ROW EXECUTE FUNCTION observe_restore()")
		require.NoError(t, err)
	}
}

func checkTaskEffects(t *testing.T, ctx context.Context, db *pgx.Conn, a *restoreCluster, dest client.Client, id string, runs map[string]string) {
	t.Helper()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	first, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "lag-run"))
	must(err)
	rows, err := db.Query(ctx, "SELECT phase,source,task_id,data FROM restore_audit ORDER BY seq")
	must(err)
	defer rows.Close()
	transfers := map[string][]string{}
	matching := map[string][]int64{}
	visibility := map[string][]string{}
	for rows.Next() {
		var phase, source, ns, wid, rid, kind string
		var taskID, scheduled int64
		var raw []byte
		must(rows.Scan(&phase, &source, &taskID, &raw))
		switch source {
		case "transfer_tasks":
			var task persistence.TransferTaskInfo
			must(proto.Unmarshal(raw, &task))
			if task.TaskType != serverenums.TASK_TYPE_TRANSFER_WORKFLOW_TASK {
				continue
			}
			ns, wid, rid, scheduled = task.NamespaceId, task.WorkflowId, task.RunId, task.ScheduledEventId
			kind = task.TaskType.String()
		case "visibility_tasks":
			var task persistence.VisibilityTaskInfo
			must(proto.Unmarshal(raw, &task))
			ns, wid, rid = task.NamespaceId, task.WorkflowId, task.RunId
			kind = task.TaskType.String()
		default:
			var task persistence.AllocatedTaskInfo
			must(proto.Unmarshal(raw, &task))
			ns, wid, rid, scheduled = task.Data.NamespaceId, task.Data.WorkflowId, task.Data.RunId, task.Data.ScheduledEventId
			kind = "Matching"
		}
		if ns != id {
			continue
		}
		require.Equal(t, runs[rid], wid)
		t.Logf("task phase=%s source=%s type=%s task=%d workflow=%s run=%s scheduled=%d", phase, source, kind, taskID, wid, rid, scheduled)
		switch source {
		case "visibility_tasks":
			visibility[rid] = append(visibility[rid], phase)
		case "transfer_tasks":
			require.Equal(t, int64(2), scheduled)
			transfers[rid] = append(transfers[rid], phase)
		default:
			require.Equal(t, int64(2), scheduled)
			matching[rid] = append(matching[rid], taskID)
		}
	}
	must(rows.Err())
	for rid, wid := range runs {
		want := []string{"seed", "successor"}
		if rid == string(first) {
			want = []string{"seed", "original", "successor"}
		}
		t.Logf("before poll workflow=%s transfers=%v visibility=%v matching=%v", wid, transfers[rid], visibility[rid], matching[rid])
		require.Equal(t, want, transfers[rid])
		for _, phase := range want {
			require.Contains(t, visibility[rid], phase)
		}
		require.NotEmpty(t, matching[rid])
	}
	const target = "evals-restore-target"
	seen := map[string]bool{}
	for range runs {
		poll, cancel := context.WithTimeout(ctx, 20*time.Second)
		task, err := a.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: target, TaskQueue: &tq.TaskQueue{Name: "unpolled"}, Identity: "restore-effects"})
		cancel()
		must(err)
		require.NotEmpty(t, task.TaskToken)
		rid := task.WorkflowExecution.RunId
		require.Equal(t, runs[rid], task.WorkflowExecution.WorkflowId)
		require.False(t, seen[rid])
		seen[rid] = true
		require.Equal(t, int64(3), task.StartedEventId)
		complete := &command.Command{
			CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes:  &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}},
		}
		_, err = a.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: target, TaskToken: task.TaskToken, Identity: "restore-effects", Commands: []*command.Command{complete}})
		must(err)
	}
	for rid, wid := range runs {
		h := dest.GetWorkflowHistory(ctx, wid, rid, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for i, want := range []enums.EventType{enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED} {
			event, err := h.Next()
			must(err)
			require.Equal(t, int64(i+1), event.EventId)
			require.Equal(t, want, event.EventType)
		}
		require.False(t, h.HasNext())
	}
	for _, cluster := range []string{"active", "standby"} {
		open := func(name string) *pgx.Conn {
			conn, err := pgx.Connect(ctx, "host=127.0.0.1 port=5432 user=temporal password=temporal sslmode=disable dbname="+name+"_"+cluster)
			must(err)
			return conn
		}
		store, vis := open("global"), open("visibility")
		defer store.Close(ctx)
		defer vis.Close(ctx)
		for rid, wid := range runs {
			require.Eventually(t, func() bool {
				var n int
				err := store.QueryRow(ctx, `SELECT count(*) FROM executions e JOIN current_executions c USING(shard_id,namespace_id,workflow_id,run_id)
WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2 AND run_id=uuid_send($3::text::uuid) AND next_event_id=6 AND c.status=$4`, id, wid, rid, int32(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED)).Scan(&n)
				if err != nil || n != 1 {
					return false
				}
				err = vis.QueryRow(ctx, "SELECT count(*) FROM executions_visibility WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3 AND status=$4 AND close_time IS NOT NULL", id, wid, rid, int32(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED)).Scan(&n)
				return err == nil && n == 1
			}, 30*time.Second, 250*time.Millisecond, cluster, wid)
			t.Logf("durable cluster=%s workflow=%s run=%s history=5 current=completed visibility=closed", cluster, wid, rid)
		}
	}
}

// Freeze the pre-poll population. Later close and cleanup tasks are separate.
type taskCohort struct {
	db      *pgx.Conn
	ids     []int64
	present map[int64]bool
	cut     map[int64]matchingCut
	lastAck map[string]int64
}

func captureCohort(t *testing.T, ctx context.Context, db *pgx.Conn, id string, runs map[string]string) *taskCohort {
	t.Helper()
	c := &taskCohort{db: db, present: map[int64]bool{}}
	rows, err := db.Query(ctx, "SELECT seq,source,phase,row_key::text,data FROM restore_audit ORDER BY seq")
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var seq, event int64
		var source, phase, key, ns, rid, wid, kind string
		var data []byte
		require.NoError(t, rows.Scan(&seq, &source, &phase, &key, &data))
		switch source {
		case "transfer_tasks":
			var task persistence.TransferTaskInfo
			require.NoError(t, proto.Unmarshal(data, &task))
			if task.TaskType != serverenums.TASK_TYPE_TRANSFER_WORKFLOW_TASK {
				continue
			}
			ns, rid, wid, event, kind = task.NamespaceId, task.RunId, task.WorkflowId, task.ScheduledEventId, task.TaskType.String()
		case "visibility_tasks":
			var task persistence.VisibilityTaskInfo
			require.NoError(t, proto.Unmarshal(data, &task))
			ns, rid, wid, kind = task.NamespaceId, task.RunId, task.WorkflowId, task.TaskType.String()
		default:
			var task persistence.AllocatedTaskInfo
			require.NoError(t, proto.Unmarshal(data, &task))
			ns, rid, wid, event, kind = task.Data.NamespaceId, task.Data.RunId, task.Data.WorkflowId, task.Data.ScheduledEventId, "Matching"
		}
		if ns != id {
			continue
		}
		require.Contains(t, runs, rid)
		require.Equal(t, runs[rid], wid)
		if source != "visibility_tasks" {
			require.Equal(t, int64(2), event)
		}
		c.ids = append(c.ids, seq)
		c.present[seq] = true
		t.Logf("insert db=%s seq=%d phase=%s run=%s workflow=%s kind=%s key=%s", db.Config().Database, seq, phase, rid, wid, kind, key)
	}
	require.NoError(t, rows.Err())
	require.NotEmpty(t, c.ids)
	return c
}

func (c *taskCohort) sample(t *testing.T, ctx context.Context, label string) {
	t.Helper()
	var parts []string
	for _, table := range []string{"transfer_tasks", "visibility_tasks", "tasks", "tasks_v2"} {
		parts = append(parts, fmt.Sprintf(`SELECT a.seq,a.source,EXISTS (
SELECT 1 FROM %s q WHERE q.task_id=a.task_id AND to_jsonb(q)-'data'-'data_encoding'=a.row_key AND q.data=a.data)
FROM restore_audit a WHERE a.source='%s' AND a.seq=ANY($1)`, table, table))
	}
	rows, err := c.db.Query(ctx, strings.Join(parts, " UNION ALL "), c.ids)
	require.NoError(t, err)
	defer rows.Close()
	var inserted, retained [3]int
	var remaining []int64
	for rows.Next() {
		var seq int64
		var source string
		var live bool
		require.NoError(t, rows.Scan(&seq, &source, &live))
		slot := map[string]int{"transfer_tasks": 0, "visibility_tasks": 1, "tasks": 2, "tasks_v2": 2}[source]
		inserted[slot]++
		if live {
			require.True(t, c.present[seq], "row reappeared: %d", seq)
			retained[slot]++
			remaining = append(remaining, seq)
		}
		c.present[seq] = live
	}
	require.NoError(t, rows.Err())
	require.Equal(t, len(c.ids), inserted[0]+inserted[1]+inserted[2])
	t.Logf("drain db=%s sample=%s transfer/visibility/matching inserted=%v retained=%v seq=%v", c.db.Config().Database, label, inserted, retained, remaining)
}

func observeDrain(t *testing.T, ctx context.Context, cohorts []*taskCohort, a *restoreCluster, dest client.Client, id string, runs map[string]string) {
	t.Helper()
	start := time.Now()
	ack := os.Getenv("RESTORE_ACK") == "true"
	swap := os.Getenv("RESTORE_MATCHING_NEXT")
	if swap != "" {
		require.True(t, ack)
		require.Contains(t, []string{"go", "rust"}, swap)
		probeClosedQueue(t, ctx, a)
	}
	samples := []int{0, 15, 30, 60, 90}
	if ack {
		samples = append(samples, 120)
	}
	for _, seconds := range samples {
		time.Sleep(time.Until(start.Add(time.Duration(seconds) * time.Second)))
		for _, c := range cohorts {
			c.sample(t, ctx, fmt.Sprintf("%ds", seconds))
		}
		if ack {
			cohorts[0].ackSample(t, ctx, id, fmt.Sprintf("idle-%d", seconds))
		} else if seconds == 0 || seconds == 30 || seconds == 60 {
			poll, cancel := context.WithTimeout(ctx, 10*time.Second)
			task, err := a.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: "evals-restore-target", TaskQueue: &tq.TaskQueue{Name: "unpolled"}, Identity: "restore-drain"})
			if err != nil {
				require.Equal(t, codes.DeadlineExceeded, status.Code(err))
			} else {
				require.Empty(t, task.TaskToken)
				require.Nil(t, task.WorkflowExecution)
			}
			cancel()
			t.Logf("post-close poll at %ds returned no workflow task", seconds)
		}
	}
	if swap != "" {
		cohorts[0].replaceMatching(t, ctx, a, id, swap)
	}
	if ack {
		cohorts[0].exerciseTraffic(t, ctx, a, dest, id)
	}
	for _, c := range cohorts {
		for rid, wid := range runs {
			var count int
			err := c.db.QueryRow(ctx, `SELECT count(*) FROM executions e JOIN current_executions c USING(shard_id,namespace_id,workflow_id,run_id)
WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2 AND run_id=uuid_send($3::text::uuid) AND next_event_id=6 AND c.status=$4`, id, wid, rid, int32(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED)).Scan(&count)
			require.NoError(t, err)
			require.Equal(t, 1, count)
		}
	}
}

// This fixture uses V1 Matching rows on subqueue zero. Join by both physical
// partition keys and refuse to interpret a different storage format as V1.
func (c *taskCohort) ackSample(t *testing.T, ctx context.Context, id, label string) {
	t.Helper()
	rows, err := c.db.Query(ctx, `
SELECT a.seq,a.task_id,q.range_id,q.data,
       EXISTS (SELECT 1 FROM tasks t WHERE t.range_hash=q.range_hash AND t.task_queue_id=q.task_queue_id AND t.task_id=a.task_id AND t.data=a.data),
       (SELECT count(*) FROM restore_audit x WHERE x.phase='traffic' AND x.source='tasks' AND x.row_key->>'task_queue_id'=a.row_key->>'task_queue_id')
FROM restore_audit a LEFT JOIN task_queues q ON q.range_hash=(a.row_key->>'range_hash')::bigint AND q.task_queue_id=(a.row_key->>'task_queue_id')::bytea
WHERE a.source IN ('tasks','tasks_v2') AND a.seq=ANY($1) ORDER BY a.seq`, c.ids)
	require.NoError(t, err)
	defer rows.Close()
	if c.lastAck == nil {
		c.lastAck = make(map[string]int64)
	}
	var total, live, covered, ackedLive int
	for rows.Next() {
		var seq, task, generation, traffic int64
		var data []byte
		var present bool
		require.NoError(t, rows.Scan(&seq, &task, &generation, &data, &present, &traffic))
		var q persistence.TaskQueueInfo
		require.NoError(t, proto.Unmarshal(data, &q))
		require.Equal(t, id, q.NamespaceId)
		require.Equal(t, enums.TASK_QUEUE_TYPE_WORKFLOW, q.TaskType)
		if len(q.Subqueues) > 0 {
			require.Equal(t, q.Subqueues[0].AckLevel, q.AckLevel)
		}
		if previous, ok := c.lastAck[q.Name]; ok {
			require.GreaterOrEqual(t, q.AckLevel, previous, "ack regression on %s at %s", q.Name, label)
		}
		c.lastAck[q.Name] = q.AckLevel
		if label == "cut" && present && task <= q.AckLevel {
			c.cut[seq] = matchingCut{generation, q.AckLevel}
		}
		if cut, ok := c.cut[seq]; ok {
			require.GreaterOrEqual(t, q.AckLevel, cut.ack)
			if label == "offline" {
				require.True(t, present, "acknowledged row %d disappeared before takeover", seq)
			}
			if label == "traffic-75" {
				require.Greater(t, generation, cut.generation)
				require.Positive(t, traffic)
				require.False(t, present, "successor retained acknowledged row %d after fresh traffic", seq)
			}
		}
		total++
		if task <= q.AckLevel {
			covered++
			if present {
				ackedLive++
			}
		}
		if present {
			live++
		}
		t.Logf("ack sample=%s seq=%d partition=%s range=%d task=%d ack=%d backlog=%d present=%t traffic=%d", label, seq, q.Name, generation, task, q.AckLevel, q.ApproximateBacklogCount, present, traffic)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, 7, total)
	t.Logf("ack summary sample=%s rows=%d persistedAckCovers=%d retained=%d retainedAtOrBelowAck=%d", label, total, covered, live, ackedLive)
}

func (c *taskCohort) exerciseTraffic(t *testing.T, ctx context.Context, a *restoreCluster, dest client.Client, id string) {
	t.Helper()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	const target = "evals-restore-target"
	_, err := c.db.Exec(ctx, "UPDATE restore_phase SET phase='traffic'")
	must(err)
	fresh := map[string]string{}
	count := 32
	rollover := os.Getenv("RESTORE_ROLLOVER") == "true"
	dispatch := os.Getenv("RESTORE_DISPATCH_CRASH") == "true"
	started := make(map[string]bool)
	pollFor := func(limit time.Duration) (*wf.PollWorkflowTaskQueueResponse, error) {
		attempt, cancel := context.WithTimeout(ctx, limit)
		defer cancel()
		return a.workflow.PollWorkflowTaskQueue(attempt, &wf.PollWorkflowTaskQueueRequest{Namespace: target, TaskQueue: &tq.TaskQueue{Name: "unpolled"}, Identity: "restore-ack"})
	}
	if rollover {
		require.NotEmpty(t, c.cut)
		count = 64
	}
	for i := range count {
		r, err := dest.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: fmt.Sprintf("ack-control-%02d", i), TaskQueue: "unpolled"}, "target")
		must(err)
		fresh[r.GetRunID()] = r.GetID()
	}
	require.Len(t, fresh, count)
	require.Eventually(t, func() bool {
		var n int
		err := c.db.QueryRow(ctx, `SELECT count(*) FROM restore_audit WHERE phase='traffic' AND source='tasks'
AND substring((row_key->>'task_queue_id')::bytea FROM 1 FOR 16)=uuid_send($1::text::uuid)`, id).Scan(&n)
		return err == nil && n >= len(fresh)
	}, 30*time.Second, 250*time.Millisecond)
	c.ackSample(t, ctx, id, "enqueued")
	var pending map[string]matchingCut
	if rollover {
		pending = c.pendingPartitions(t, ctx, id, fresh, nil, nil)
		old := a.peers[0]
		side := os.Getenv("RESTORE_MATCHING_NEXT")
		_, err := verifiedExecutable(old.Process.Pid, side)
		must(err)
		if dispatch {
			// Keep timeout retries separate from the original 64 audited inserts.
			_, err = c.db.Exec(ctx, "UPDATE restore_phase SET phase='dispatch'")
			must(err)
			const workers = 8
			type result struct {
				task *wf.PollWorkflowTaskQueueResponse
				err  error
			}
			replies := make(chan result, workers)
			ready := make(chan struct{}, workers)
			begin := make(chan struct{})
			for range workers {
				go func() {
					ready <- struct{}{}
					<-begin
					task, err := pollFor(7 * time.Second)
					replies <- result{task, err}
				}()
			}
			for range workers {
				<-ready
			}
			close(begin)
			delivered := make(map[string]bool)
			for i := range workers {
				r := <-replies
				if i == 0 {
					must(r.err)
					require.NotEmpty(t, r.task.GetTaskToken())
					must(old.Process.Kill())
				}
				if r.err != nil {
					t.Logf("dispatch interrupted poll=%d error=%v", i, r.err)
					require.Contains(t, []codes.Code{codes.Unavailable, codes.Canceled, codes.DeadlineExceeded, codes.FailedPrecondition}, status.Code(r.err))
					continue
				}
				if len(r.task.GetTaskToken()) == 0 {
					require.Nil(t, r.task.GetWorkflowExecution())
					continue
				}
				run := r.task.GetWorkflowExecution().GetRunId()
				require.Contains(t, fresh, run)
				require.Equal(t, fresh[run], r.task.WorkflowExecution.WorkflowId)
				require.False(t, delivered[run])
				require.Equal(t, int64(3), r.task.StartedEventId)
				require.Equal(t, int32(1), r.task.Attempt)
				delivered[run] = true
			}
			require.Error(t, old.Wait())
			// A committed start may have lost its reply. Leave all attempts unfinished.
			for run, wid := range fresh {
				h := dest.GetWorkflowHistory(ctx, wid, run, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				for h.HasNext() {
					event, err := h.Next()
					must(err)
					if event.EventType == enums.EVENT_TYPE_WORKFLOW_TASK_STARTED {
						require.Equal(t, int64(3), event.EventId)
						started[run] = true
					}
				}
				if delivered[run] {
					require.True(t, started[run])
				}
			}
			require.LessOrEqual(t, len(started), workers)
			t.Logf("dispatch crash pollers=%d delivered=%d started=%d pending=%d", workers, len(delivered), len(started), count-len(started))
		} else {
			must(old.Process.Kill())
			require.Error(t, old.Wait())
		}
		c.pendingPartitions(t, ctx, id, fresh, pending, started)
		receiver := side
		if os.Getenv("RESTORE_CROSS_ROLLOVER") == "true" {
			receiver = map[string]string{"go": "rust", "rust": "go"}[side]
			require.NotEmpty(t, receiver)
		}
		service := *a
		service.env = old.Env
		next, err := service.launch(ctx, os.Getenv(strings.ToUpper(receiver)+"_SERVER"), "matching-rollover", "matching")
		must(err)
		a.peers[0] = next
		require.NotEqual(t, old.Process.Pid, next.Process.Pid)
		_, err = verifiedExecutable(next.Process.Pid, receiver)
		must(err)
		must(awaitRestore(ctx, "rollover Matching ready", func(ctx context.Context) error {
			_, err := a.workflow.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: target, TaskQueue: &tq.TaskQueue{Name: "unpolled"}, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
			return err
		}))
		t.Logf("rollover %s pid=%d -> %s pid=%d pending=%d", side, old.Process.Pid, receiver, next.Process.Pid, count)
	}
	limit := 12 * time.Second
	if dispatch {
		limit = 40 * time.Second
	}
	for range len(fresh) {
		task, err := pollFor(limit)
		must(err)
		require.NotEmpty(t, task.TaskToken)
		rid := task.WorkflowExecution.RunId
		require.Contains(t, fresh, rid)
		require.Equal(t, fresh[rid], task.WorkflowExecution.WorkflowId)
		if started[rid] {
			require.Equal(t, int64(6), task.StartedEventId)
			require.Equal(t, int32(2), task.Attempt)
		} else {
			require.Equal(t, int64(3), task.StartedEventId)
			require.Equal(t, int32(1), task.Attempt)
		}
		delete(fresh, rid)
		complete := &command.Command{
			CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes:  &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}},
		}
		_, err = a.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: target, TaskToken: task.TaskToken, Identity: "restore-ack", Commands: []*command.Command{complete}})
		must(err)
		if dispatch {
			want := []enums.EventType{enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED}
			if started[rid] {
				want = append(want, enums.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED)
			}
			want = append(want, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
			h := dest.GetWorkflowHistory(ctx, task.WorkflowExecution.WorkflowId, rid, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for i, typ := range want {
				event, err := h.Next()
				must(err)
				require.Equal(t, int64(i+1), event.EventId)
				require.Equal(t, typ, event.EventType)
				if typ == enums.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT {
					require.Equal(t, enums.TIMEOUT_TYPE_START_TO_CLOSE, event.GetWorkflowTaskTimedOutEventAttributes().GetTimeoutType())
				}
			}
			require.False(t, h.HasNext())
		}
	}
	require.Empty(t, fresh)
	start := time.Now()
	for _, seconds := range []int{0, 15, 30, 75} {
		time.Sleep(time.Until(start.Add(time.Duration(seconds) * time.Second)))
		label := fmt.Sprintf("traffic-%d", seconds)
		c.sample(t, ctx, label)
		c.ackSample(t, ctx, id, label)
	}
	task, err := pollFor(12 * time.Second)
	if err != nil {
		require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	} else {
		require.Empty(t, task.TaskToken)
		require.Nil(t, task.WorkflowExecution)
	}
	if rollover {
		c.pendingPartitions(t, ctx, id, nil, pending, nil)
	}
	t.Logf("%d distinct fresh tasks completed and no extra delivery", count)
}

func (c *taskCohort) pendingPartitions(t *testing.T, ctx context.Context, id string, fresh map[string]string, prior map[string]matchingCut, started map[string]bool) map[string]matchingCut {
	t.Helper()
	rows, err := c.db.Query(ctx, `
SELECT a.task_id,a.data,q.range_id,q.data,
       EXISTS (SELECT 1 FROM tasks t WHERE t.range_hash=q.range_hash AND t.task_queue_id=q.task_queue_id AND t.task_id=a.task_id AND t.data=a.data)
FROM restore_audit a JOIN task_queues q ON q.range_hash=(a.row_key->>'range_hash')::bigint AND q.task_queue_id=(a.row_key->>'task_queue_id')::bytea
WHERE a.phase='traffic' AND a.source='tasks' AND substring(q.task_queue_id FROM 1 FOR 16)=uuid_send($1::text::uuid) ORDER BY a.seq`, id)
	require.NoError(t, err)
	defer rows.Close()
	partitions := make(map[string]matchingCut)
	seen := make(map[string]bool)
	for rows.Next() {
		var taskID, generation int64
		var payload, data []byte
		var present bool
		require.NoError(t, rows.Scan(&taskID, &payload, &generation, &data, &present))
		var queue persistence.TaskQueueInfo
		var task persistence.AllocatedTaskInfo
		require.NoError(t, proto.Unmarshal(data, &queue))
		require.NoError(t, proto.Unmarshal(payload, &task))
		require.NotNil(t, task.Data)
		require.Equal(t, taskID, task.TaskId)
		require.Equal(t, id, task.Data.NamespaceId)
		require.Equal(t, int64(2), task.Data.ScheduledEventId)
		require.Equal(t, id, queue.NamespaceId)
		require.Equal(t, enums.TASK_QUEUE_TYPE_WORKFLOW, queue.TaskType)
		require.False(t, seen[task.Data.RunId])
		seen[task.Data.RunId] = true
		current := matchingCut{generation, queue.AckLevel}
		if fresh != nil {
			require.Contains(t, fresh, task.Data.RunId)
			require.Equal(t, fresh[task.Data.RunId], task.Data.WorkflowId)
			if !started[task.Data.RunId] {
				require.True(t, present)
				require.Greater(t, taskID, queue.AckLevel)
			}
			require.Equal(t, generation, (taskID-1)/100000+1)
			if prior != nil {
				require.Equal(t, prior[queue.Name].generation, generation)
				require.GreaterOrEqual(t, queue.AckLevel, prior[queue.Name].ack)
			}
		} else {
			require.Contains(t, prior, queue.Name)
			require.Greater(t, generation, prior[queue.Name].generation)
			require.GreaterOrEqual(t, queue.AckLevel, taskID, queue.Name)
		}
		partitions[queue.Name] = current
	}
	require.NoError(t, rows.Err())
	require.Len(t, seen, 64)
	require.ElementsMatch(t, []string{"unpolled", "/_sys/unpolled/1", "/_sys/unpolled/2", "/_sys/unpolled/3"}, partitionNames(partitions))
	t.Logf("rollover offline=%t drained=%t tasks=%d partitions(range,ack)=%v", prior != nil && fresh != nil, fresh == nil, len(seen), partitions)
	return partitions
}

func partitionNames(partitions map[string]matchingCut) []string {
	names := make([]string, 0, len(partitions))
	for name := range partitions {
		names = append(names, name)
	}
	return names
}

type matchingCut struct {
	generation int64
	ack        int64
}

// Let ordinary polls encounter stale copies while all original runs are closed.
func probeClosedQueue(t *testing.T, ctx context.Context, a *restoreCluster) {
	t.Helper()
	results := make(chan error, 12)
	for range cap(results) {
		go func() {
			poll, cancel := context.WithTimeout(ctx, 12*time.Second)
			defer cancel()
			task, err := a.workflow.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: "evals-restore-target", TaskQueue: &tq.TaskQueue{Name: "unpolled"}, Identity: "restore-replacement"})
			if status.Code(err) == codes.DeadlineExceeded {
				err = nil
			}
			if task != nil && (len(task.TaskToken) > 0 || task.WorkflowExecution != nil) {
				err = fmt.Errorf("stale delivery %v", task.WorkflowExecution)
			}
			results <- err
		}()
	}
	for range cap(results) {
		require.NoError(t, <-results)
	}
	t.Log("12 bounded polls yielded no stale task")
}

func (c *restoreCluster) launchRetainedMatching(ctx context.Context, predecessor string) (*exec.Cmd, error) {
	label := "matching-original"
	expected := "go"
	if os.Getenv("RESTORE_RUST_MATCHING_FIRST") == "true" {
		label = "matching-rust"
		expected = "rust"
	}
	if c.name != "active" || os.Getenv("RESTORE_MATCHING_NEXT") == "" || predecessor != expected {
		return nil, fmt.Errorf("expected active %s Matching predecessor", expected)
	}
	base, err := filepath.Abs(os.Getenv("DYNAMIC_CONFIG"))
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(base)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(os.Getenv("RESULTS"), "matching-predecessor.yaml")
	data = append(data, `
matching.taskDeleteInterval:
  - value: 15m
    constraints:
      namespace: evals-restore-target
      taskQueueName: unpolled
`...)
	if err := os.WriteFile(path, data, 0600); err != nil {
		return nil, err
	}
	service := *c
	service.env = slices.Clone(c.env)
	index := slices.Index(service.env, "DYNAMIC_CONFIG_FILE_PATH="+base)
	if index < 0 {
		return nil, fmt.Errorf("missing original Matching config %s", base)
	}
	service.env[index] = "DYNAMIC_CONFIG_FILE_PATH=" + path
	return service.launch(ctx, os.Getenv(strings.ToUpper(predecessor)+"_SERVER"), label, "matching")
}

func (c *taskCohort) replaceMatching(t *testing.T, ctx context.Context, a *restoreCluster, id, side string) {
	t.Helper()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	c.cut = make(map[int64]matchingCut)
	c.ackSample(t, ctx, id, "cut")
	require.NotEmpty(t, c.cut, "replacement requires acknowledged residual rows")
	old := a.peers[0]
	require.Equal(t, []string{"--service", "matching"}, old.Args[len(old.Args)-2:])
	predecessor := "go"
	if os.Getenv("RESTORE_RUST_MATCHING_FIRST") == "true" {
		predecessor = "rust"
	}
	_, err := verifiedExecutable(old.Process.Pid, predecessor)
	must(err)
	must(old.Process.Kill())
	require.Error(t, old.Wait())
	c.ackSample(t, ctx, id, "offline")
	// Launch with the original service environment, excluding scoped Worker options.
	service := *a
	service.env = slices.Clone(old.Env)
	index := slices.Index(service.env, "DYNAMIC_CONFIG_FILE_PATH="+filepath.Join(os.Getenv("RESULTS"), "matching-predecessor.yaml"))
	require.NotEqual(t, -1, index)
	base, err := filepath.Abs(os.Getenv("DYNAMIC_CONFIG"))
	must(err)
	service.env[index] = "DYNAMIC_CONFIG_FILE_PATH=" + base
	t.Logf("%s predecessor retained unpolled rows with 15m delete interval, successor uses %s", predecessor, base)
	next, err := service.launch(ctx, os.Getenv(strings.ToUpper(side)+"_SERVER"), "matching-next", "matching")
	must(err)
	a.peers[0] = next
	require.NotEqual(t, old.Process.Pid, next.Process.Pid)
	_, err = verifiedExecutable(next.Process.Pid, side)
	must(err)
	t.Logf("Matching %s pid=%d replaced by %s pid=%d acknowledged residuals=%v", predecessor, old.Process.Pid, side, next.Process.Pid, c.cut)
	must(awaitRestore(ctx, "successor Matching ready", func(ctx context.Context) error {
		_, err := a.workflow.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{Namespace: "evals-restore-target", TaskQueue: &tq.TaskQueue{Name: "unpolled"}, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
		return err
	}))
	probeClosedQueue(t, ctx, a)
	c.ackSample(t, ctx, id, "successor")
	_, err = verifiedExecutable(next.Process.Pid, side)
	must(err)
}
