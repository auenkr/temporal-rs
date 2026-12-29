package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	admin "go.temporal.io/server/api/adminservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	restore "go.temporal.io/server/service/worker/restorenamespace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestRestoreLive(t *testing.T) {
	const control = "evals-restore-control"
	const target = "evals-restore-target"
	for key, want := range map[string]string{"GITHUB_ACTIONS": "true", "EVALS_SCENARIO": "restore_live", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_restore_live", "VISIBILITY_DBNAME": "temporal_restore_live_visibility"} {
		require.Equal(t, want, os.Getenv(key), key)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	dir := os.Getenv("RESULTS")
	require.True(t, filepath.IsAbs(dir))
	file := func(name string) string { return filepath.Join(dir, name) }
	write := func(name string, b []byte) { must(os.WriteFile(file(name), b, 0600)) }
	compete := os.Getenv("RESTORE_CASE") == "compete"
	if compete {
		cfg, err := os.ReadFile(os.Getenv("DYNAMIC_CONFIG"))
		must(err)
		write("compete.yaml", append(cfg, []byte("\nsystem.enableActivityEagerExecution:\n  - value: false\n")...))
		t.Setenv("DYNAMIC_CONFIG", file("compete.yaml"))
	}
	env, err := serverEnvironment()
	must(err)
	env = append(env, "GITHUB_ACTIONS=true", "RESTORE_DIR="+dir, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+control)
	startup := os.Getenv("RESTORE_PATH") == "startup"
	const selector = "TEMPORAL_WORKER_RESTORE_EVAL_TARGET="
	if startup {
		env = append(env, selector+target)
	}
	const eager = "TEMPORAL_WORKER_RESTORE_EVAL_TARGETS="
	const discover = "TEMPORAL_WORKER_RESTORE_EVAL_DISCOVERY_TARGETS="
	const targets = target + ",evals-restore-second"
	multi := os.Getenv("RESTORE_PATH") == "startup-eager"
	late := os.Getenv("RESTORE_PATH") == "startup-discovery"
	if multi {
		env = append(env, eager+targets)
	} else if late {
		env = append(env, discover+targets)
	}
	if os.Getenv("RESTORE_CASE") == "discovery" {
		env = append(env, "RESTORE_DISCOVERY=1", "RESTORE_OVERLAP=1")
	}
	if compete {
		env = append(env, "RESTORE_COMPETE=1")
	}
	if os.Getenv("RESTORE_CASE") == "shared" || compete {
		env = append(env, "RESTORE_SHARED=1")
	}
	if os.Getenv("RESTORE_CASE") == "overlap" || os.Getenv("RESTORE_CASE") == "shared" || compete {
		env = append(env, "RESTORE_OVERLAP=1")
	}
	impl := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": cluster.Go}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: dir, Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	must(err)
	defer c.Kill()
	peers := c.PIDs()
	must(c.StopService("worker"))
	compose := os.Getenv("RESTORE_PATH") == "compose" || startup
	first, second := cluster.Rust, cluster.Rust
	switch os.Getenv("RESTORE_PATH") {
	case "go-rust", "route-go":
		first = cluster.Go
	case "rust-go":
		second = cluster.Go
	case "", "rust-rust", "compose", "route-rust", "startup", "startup-eager", "startup-discovery":
	default:
		t.Fatal("unsupported restore path")
	}
	t.Logf("restore path=%s", os.Getenv("RESTORE_PATH"))
	start := func(owner string) int {
		impl["worker"] = owner
		must(c.StartService(ctx, "worker"))
		pids := c.PIDs()
		for service, side := range impl {
			_, err := verifiedExecutable(pids[service], side)
			must(err)
			if service != "worker" {
				require.Equal(t, peers[service], pids[service])
			}
		}
		return pids["worker"]
	}
	identity := func(owner string, pid int) string {
		if owner == cluster.Go {
			return fmt.Sprintf("restore-go-%d@%s", pid, control)
		}
		return fmt.Sprintf("temporal-system@rust-global-%d@%s", pid, control)
	}
	dial := func(name string) client.Client {
		cl, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: name})
		must(err)
		if name != "temporal-system" {
			_, err = cl.WorkflowService().RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
			must(err)
			require.Eventually(t, func() bool {
				_, err := cl.CountWorkflow(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: name})
				return err == nil
			}, 30*time.Second, 200*time.Millisecond)
		}
		return cl
	}
	sys := dial("temporal-system")
	defer sys.Close()
	scoped := dial(control)
	defer scoped.Close()
	reject := func(setting, reason string) {
		t.Helper()
		attempt, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		cmd := exec.CommandContext(attempt, os.Getenv("RUST_SERVER"), "--allow-no-auth", "start", "--service", "worker")
		cmd.Env = append(append([]string{}, env...), setting)
		out, err := cmd.CombinedOutput()
		require.NoError(t, attempt.Err(), setting)
		require.Error(t, err, setting)
		require.Contains(t, string(out), reason, setting)
		t.Logf("startup rejected %s", setting)
	}
	if path := os.Getenv("RESTORE_PATH"); path == "route-go" || path == "route-rust" || multi || late {
		checkRestoreRouting(t, ctx, sys, scoped, dial, first, func() *restoreHosts {
			if multi || late {
				list, other := eager, discover
				if late {
					list, other = discover, eager
				}
				invalid := map[string]string{
					selector + target:                            "restore target selectors are mutually exclusive",
					other + targets:                              "restore target selectors are mutually exclusive",
					list + target + "," + target:                 "restore needs distinct isolated",
					list + target + ",":                          "restore needs distinct isolated",
					list + target + ",temporal-system":           "restore needs distinct isolated",
					list + target + "," + control:                "restore needs distinct isolated",
					list + target + ",evals-restore-*":           "restore needs distinct isolated",
					"TEMPORAL_WORKER_NAMESPACE_REPLICATION=true": "restore needs distinct isolated",
					"TEMPORAL_WORKER_BATCH_NAMESPACE=evals-test": "restore needs distinct isolated",
				}
				if multi {
					invalid[list+target+",evals-restore-missing"] = "evals-restore-missing"
				}
				for setting, reason := range invalid {
					reject(setting, reason)
				}
			}
			pid := start(first)
			hosts := &restoreHosts{pids: map[string]int{identity(first, pid): pid}, seen: map[string]map[string]bool{}}
			if compete {
				hosts.compete(t, ctx, scoped, env)
			}
			return hosts
		})
		return
	}
	dest := dial(target)
	defer dest.Close()
	runs := map[string]string{}
	for i := range 3 {
		r, err := dest.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: fmt.Sprintf("target-%d", i), TaskQueue: "unpolled"}, "target")
		must(err)
		runs[r.GetRunID()] = r.GetID()
	}
	require.Eventually(t, func() bool {
		r, err := dest.CountWorkflow(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: target})
		return err == nil && r.Count == 3
	}, 30*time.Second, 200*time.Millisecond)
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer conn.Close()
	_, err = op.NewOperatorServiceClient(conn).RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: target})
	must(err)
	adm := admin.NewAdminServiceClient(conn)
	get := &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: target}}
	before, err := adm.GetNamespace(ctx, get)
	must(err)
	require.Equal(t, enums.NAMESPACE_RESTORE_STATE_RUNNING, before.GetRestoreInfo().GetState())
	require.NotEmpty(t, before.RestoreInfo.RestoreId)
	original := restore.WorkflowID(before.Info.Id, before.RestoreInfo.RestoreId)
	dc := converter.GetDefaultDataConverter()
	pending := func() restore.RestoreJobInput {
		events := sys.GetWorkflowHistory(ctx, original, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		first, err := events.Next()
		must(err)
		var job restore.RestoreJobInput
		must(dc.FromPayloads(first.GetWorkflowExecutionStartedEventAttributes().Input, &job))
		second, err := events.Next()
		must(err)
		require.NotNil(t, second.GetWorkflowTaskScheduledEventAttributes())
		require.False(t, events.HasNext())
		return job
	}
	job := pending()
	require.Equal(t, restore.RestoreJobInput{NamespaceID: before.Info.Id, RestoreID: before.RestoreInfo.RestoreId, RestoreVersion: before.ConfigVersion}, job)
	if !compose {
		write("target.id", []byte(job.NamespaceID))
	}
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/temporal_restore_live?sslmode=disable")
	must(err)
	defer db.Close(ctx)
	if startup {
		for i, settings := range [][]string{
			{selector},
			{selector + "temporal-system"},
			{selector + control},
			{selector + "evals-restore-*"},
			{selector + "evals-restore-missing"},
			{"TEMPORAL_WORKER_BATCH_NAMESPACE=evals-restore-batch"},
			{"TEMPORAL_WORKER_NAMESPACE_REPLICATION=true"},
			{"TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE=temporal-system"},
		} {
			attempt, stop := context.WithTimeout(ctx, 20*time.Second)
			cmd := exec.CommandContext(attempt, os.Getenv("RUST_SERVER"), "--allow-no-auth", "start", "--service", "worker")
			cmd.Env = append(append([]string{}, env...), settings...)
			out, err := cmd.CombinedOutput()
			write(fmt.Sprintf("rejected-%d.log", i), out)
			require.NoError(t, attempt.Err(), settings)
			stop()
			require.Error(t, err, settings)
			require.Contains(t, string(out), "TEMPORAL_WORKER_RESTORE_EVAL_TARGET:", settings)
			if i != 4 {
				require.Contains(t, string(out), "restore needs distinct isolated control and target namespaces", settings)
			} else {
				require.Contains(t, string(out), "evals-restore-missing")
			}
			t.Logf("startup rejected %v", settings)
		}
		require.Equal(t, job, pending())
	}
	a := start(first)
	if compose {
		wrong := job
		wrong.NamespaceID = "32049b68-7872-4094-8e63-d0dd59896a83"
		bad, err := scoped.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "wrong-target", TaskQueue: "default-worker-tq"}, restore.WorkflowName, wrong)
		must(err)
		require.ErrorContains(t, bad.Get(ctx, nil), "invalid restore namespace")
		still, err := adm.GetNamespace(ctx, get)
		must(err)
		require.True(t, proto.Equal(before.RestoreInfo, still.RestoreInfo))
		require.Equal(t, before.ConfigVersion, still.ConfigVersion)
		t.Log("rejected system namespace job, real restore unchanged")
	}
	run, err := scoped.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "scoped-restore", TaskQueue: "default-worker-tq"}, restore.WorkflowName, job)
	must(err)
	const where = " FROM activity_info_maps WHERE run_id=uuid_send($1::text::uuid)"
	var schedule int64
	b := a
	var result restore.RefreshStats
	if compose {
		must(run.Get(ctx, &result))
		require.False(t, result.RefreshStartTime.IsZero())
		require.Equal(t, restore.RefreshStats{TotalEstimate: 3, ProcessedCount: 3, RefreshStartTime: result.RefreshStartTime}, result)
	} else {
		var raw, token []byte
		var checkpoint restore.RefreshHeartbeat
		require.Eventually(t, func() bool {
			blocked, err := os.ReadFile(file("blocked.token"))
			if err != nil || len(blocked) == 0 {
				return false
			}
			var data []byte
			var sid int64
			if db.QueryRow(ctx, "SELECT schedule_id,data"+where, run.GetRunID()).Scan(&sid, &data) != nil {
				return false
			}
			var info persistence.ActivityInfo
			var hb restore.RefreshHeartbeat
			if proto.Unmarshal(data, &info) != nil || info.LastHeartbeatUpdateTime == nil || dc.FromPayloads(info.LastHeartbeatDetails, &hb) != nil || !bytes.Equal(blocked, hb.PageToken) {
				return false
			}
			raw, token, schedule, checkpoint = data, blocked, sid, hb
			return true
		}, 90*time.Second, 300*time.Millisecond)
		write("attempt-one.pb", raw)
		var info persistence.ActivityInfo
		must(proto.Unmarshal(raw, &info))
		require.Equal(t, int32(1), info.Attempt)
		require.Equal(t, identity(first, a), info.StartedIdentity)
		require.False(t, checkpoint.ListingDone)
		require.False(t, checkpoint.RefreshStartTime.IsZero())
		require.Equal(t, restore.RefreshStats{TotalEstimate: 3, ProcessedCount: 1, RefreshStartTime: checkpoint.RefreshStartTime}, checkpoint.RefreshStats)
		files, err := filepath.Glob(file("refresh-*"))
		must(err)
		require.Len(t, files, 1)
		t.Logf("A=%d schedule=%d SQL checkpoint processed=1 token bytes=%d", a, schedule, len(token))
		must(c.CrashService("worker"))
		write("resume", nil)
		b = start(second)
		require.NotEqual(t, a, b)
		must(run.Get(ctx, &result))
		require.Equal(t, restore.RefreshStats{TotalEstimate: 3, ProcessedCount: 3, RefreshStartTime: checkpoint.RefreshStartTime}, result)
		resumed, err := os.ReadFile(file("resumed.token"))
		must(err)
		require.Equal(t, token, resumed)
		for rid, wid := range runs {
			path := file("refresh-" + rid)
			data, err := os.ReadFile(path)
			must(err)
			pid := b
			if path == files[0] {
				pid = a
			}
			require.Equal(t, fmt.Sprintf("%d %s", pid, wid), string(data))
		}
		all, err := filepath.Glob(file("refresh-*"))
		must(err)
		require.Len(t, all, 3)
	}
	events := scoped.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var names []string
	starts, completed := 0, 0
	var owners []string
	for events.HasNext() {
		e, err := events.Next()
		must(err)
		if attrs := e.GetWorkflowTaskCompletedEventAttributes(); attrs != nil {
			owners = append(owners, attrs.Identity)
		}
		require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
		if attrs := e.GetActivityTaskScheduledEventAttributes(); attrs != nil {
			names = append(names, attrs.ActivityType.Name)
		}
		if attrs := e.GetActivityTaskStartedEventAttributes(); attrs != nil {
			require.Equal(t, identity(second, b), attrs.Identity)
			if starts == 0 && !compose {
				require.Equal(t, schedule, attrs.ScheduledEventId)
				require.Equal(t, int32(2), attrs.Attempt)
				require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, attrs.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
			} else {
				require.Equal(t, int32(1), attrs.Attempt)
			}
			starts++
		}
		if e.GetActivityTaskCompletedEventAttributes() != nil {
			completed++
		}
	}
	require.Equal(t, []string{restore.RefreshExecutionsActivityName, restore.CompleteRestoreActivityName}, names)
	require.Equal(t, 2, starts)
	require.Equal(t, 2, completed)
	require.Equal(t, []string{identity(first, a), identity(second, b), identity(second, b)}, owners)
	desc, err := scoped.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
	must(err)
	var memo restore.RefreshStats
	must(dc.FromPayload(desc.WorkflowExecutionInfo.Memo.Fields[restore.StatsMemoKey], &memo))
	require.Equal(t, result, memo)
	var remaining int
	must(db.QueryRow(ctx, "SELECT count(*)"+where, run.GetRunID()).Scan(&remaining))
	require.Zero(t, remaining)
	after, err := adm.GetNamespace(ctx, get)
	must(err)
	require.Equal(t, job.RestoreID, after.GetRestoreInfo().GetRestoreId())
	require.Equal(t, enums.NAMESPACE_RESTORE_STATE_COMPLETED, after.RestoreInfo.State)
	require.NotNil(t, after.RestoreInfo.CloseTime)
	require.Greater(t, after.ConfigVersion, before.ConfigVersion)
	require.Equal(t, job, pending())
	must(sys.TerminateWorkflow(ctx, original, "", "end isolated test"))
	if compose {
		t.Logf("scoped provider pid=%d both activities attempt=1 memo=%+v restore=%s completed version=%d", a, memo, job.RestoreID, after.ConfigVersion)
	} else {
		t.Logf("B=%d resumed attempt=2 heartbeat timeout, 3 unique refreshes, memo=%+v, restore=%s completed version=%d", b, memo, job.RestoreID, after.ConfigVersion)
	}
}
