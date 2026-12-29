package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	schedule "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflow/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	servercommon "go.temporal.io/server/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Inspect History's actual CHASM root independently of the visibility API.
func listChasmRoot(t *testing.T, ctx context.Context, nsID, id string) string {
	t.Helper()
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
		"-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "-d", os.Getenv("DBNAME"),
		"-v", "ns="+nsID, "-v", "id="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"), "PGOPTIONS=-c default_transaction_read_only=on")
	cmd.Stdin = strings.NewReader(`SELECT encode(e.run_id,'hex')::uuid
FROM executions e JOIN chasm_node_maps c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND e.workflow_id=:'id'
AND octet_length(c.chasm_path)=0 AND octet_length(c.data)>0;`)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	run, err := uuid.Parse(strings.TrimSpace(string(out)))
	require.NoError(t, err, "expected one CHASM root for %s", id)
	return run.String()
}

func seedListChasm(t *testing.T, ctx context.Context, api ws.WorkflowServiceClient, ns, kind string) map[string]string {
	t.Helper()
	desc, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	nsID := desc.GetNamespaceInfo().GetId()
	require.NotEmpty(t, nsID)
	queue := &tq.TaskQueue{Name: "unpolled-" + uuid.NewString()}
	seeds := map[string]string{}
	for range 3 {
		id := uuid.NewString()
		switch kind {
		case "activity":
			started, err := api.StartActivityExecution(ctx, &ws.StartActivityExecutionRequest{
				Namespace: ns, ActivityId: id, RequestId: uuid.NewString(), Identity: "list-fixture",
				ActivityType: &common.ActivityType{Name: "UnpolledListSeed"}, TaskQueue: queue,
				ScheduleToCloseTimeout: durationpb.New(10 * time.Minute),
			})
			require.NoError(t, err)
			require.True(t, started.GetStarted())
			seeds[id] = listChasmRoot(t, ctx, nsID, id)
			require.Equal(t, started.RunId, seeds[id])
		case "scheduler":
			ordinary := os.Getenv("LIST_ORDINARY_PAUSED") == "1"
			if !ordinary {
				id = "eval-paused-" + id
			}
			req := pausedListRequest(ns, id, queue)
			created, err := api.CreateSchedule(ctx, req)
			require.NoError(t, err)
			seeds[id] = listChasmRoot(t, ctx, nsID, id)
			if ordinary {
				require.Equal(t, []byte{1, 0, 0, 0, 0, 0, 0, 0}, created.ConflictToken)
				replay, err := api.CreateSchedule(ctx, req)
				require.NoError(t, err)
				require.Equal(t, created.ConflictToken, replay.ConflictToken)
				req.RequestId = uuid.NewString()
				_, err = api.CreateSchedule(ctx, req)
				require.Error(t, err)
				require.Equal(t, codes.AlreadyExists, serviceerror.ToStatus(err).Code())
				require.Equal(t, fmt.Sprintf("schedule %q is already registered", id), serviceerror.ToStatus(err).Message())
				require.Equal(t, seeds[id], listChasmRoot(t, ctx, nsID, id))
			}
		default:
			t.Fatal("unsupported CHASM fixture")
		}
		t.Logf("persisted CHASM kind=%s id=%s run=%s", kind, id, seeds[id])
	}
	return seeds
}

func pausedListRequest(ns, id string, queue *tq.TaskQueue) *ws.CreateScheduleRequest {
	return &ws.CreateScheduleRequest{
		Namespace: ns, ScheduleId: id, RequestId: uuid.NewString(),
		Schedule: &schedule.Schedule{
			State: &schedule.ScheduleState{Paused: true},
			Spec:  &schedule.ScheduleSpec{Interval: []*schedule.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
			Action: &schedule.ScheduleAction{Action: &schedule.ScheduleAction_StartWorkflow{StartWorkflow: &wf.NewWorkflowExecutionInfo{
				WorkflowId: id + "-target", WorkflowType: &common.WorkflowType{Name: "UnstartedListSeed"}, TaskQueue: queue,
			}}},
		},
	}
}

func checkPausedHour(t *testing.T, ctx context.Context, c *cluster.Cluster, api ws.WorkflowServiceClient, ns, frontend, history string, wait func(int64)) {
	t.Helper()
	require.Equal(t, "1", os.Getenv("LIST_ORDINARY_PAUSED"))
	require.True(t, strings.HasPrefix(ns, "evals-migration-"))
	require.Empty(t, os.Getenv("LIST_PAUSED_PREACK"))
	before := c.PIDs()
	for svc, lang := range map[string]string{"history": history, "frontend": frontend, "matching": cluster.Go} {
		_, err := verifiedExecutable(before[svc], lang)
		require.NoError(t, err)
	}
	desc, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	nsID := desc.GetNamespaceInfo().GetId()
	store := pausedObserver(t, ctx)
	defer store.Close(ctx)
	cfg := store.Config()
	cfg.Database = os.Getenv("VISIBILITY_DBNAME")
	vis, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer vis.Close(ctx)
	boundary := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	require.Less(t, time.Until(boundary), 2*time.Minute)
	seeds := seedListChasm(t, ctx, api, ns, "scheduler")
	wait(3)
	type row struct {
		version int64
		next    string
		xmin    string
		memo    []byte
	}
	read := func(id string) row {
		t.Helper()
		var r row
		require.NoError(t, vis.QueryRow(ctx, `SELECT _version, search_attributes->>'TemporalDatetime01', xmin::text, memo
FROM executions_visibility WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3
AND close_time IS NULL AND (search_attributes->>'TemporalSchedulePaused')::boolean`, nsID, id, seeds[id]).Scan(&r.version, &r.next, &r.xmin, &r.memo))
		return r
	}
	describe := func(id string) *ws.DescribeScheduleResponse {
		t.Helper()
		r, err := api.DescribeSchedule(ctx, &ws.DescribeScheduleRequest{Namespace: ns, ScheduleId: id})
		require.NoError(t, err)
		require.True(t, r.GetSchedule().GetState().GetPaused())
		require.Zero(t, r.GetInfo().GetActionCount())
		return r
	}
	initial := map[string]row{}
	original := map[string]*ws.DescribeScheduleResponse{}
	for id := range seeds {
		d := describe(id)
		checkOrdinaryPaused(t, ctx, nsID, id, d)
		original[id] = d
		initial[id] = read(id)
		require.Equal(t, boundary.Format(time.RFC3339), initial[id].next)
	}
	early := boundary.Add(-5 * time.Second)
	deadline := boundary.Add(45 * time.Second)
	require.True(t, time.Now().Before(early))
	time.Sleep(time.Until(early))
	for id := range seeds {
		require.Equal(t, initial[id], read(id))
	}
	require.True(t, time.Now().Before(boundary))
	time.Sleep(time.Until(boundary))
	for id, run := range seeds {
		old := initial[id]
		var updated row
		for {
			updated = read(id)
			if updated.version > old.version {
				break
			}
			require.True(t, time.Now().Before(deadline), "no refresh for %s", id)
			time.Sleep(250 * time.Millisecond)
		}
		require.NotEqual(t, old.xmin, updated.xmin)
		require.NotEqual(t, old.memo, updated.memo)
		require.Equal(t, boundary.Add(time.Hour).Format(time.RFC3339), updated.next)
		d := describe(id)
		require.Equal(t, original[id].ConflictToken, d.ConflictToken)
		require.True(t, proto.Equal(original[id].Schedule, d.Schedule))
		require.True(t, proto.Equal(original[id].Info.CreateTime, d.Info.CreateTime))
		require.Empty(t, d.Info.RunningWorkflows)
		require.Len(t, d.Info.FutureActionTimes, 10)
		for i, at := range d.Info.FutureActionTimes {
			require.Equal(t, boundary.Add(time.Duration(i+1)*time.Hour), at.AsTime())
		}
		require.Equal(t, run, listChasmRoot(t, ctx, nsID, id))
		var targets int
		require.NoError(t, store.QueryRow(ctx, "SELECT count(*) FROM executions WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2", nsID, id+"-target").Scan(&targets))
		require.Zero(t, targets)
		t.Logf("hourly refresh history=%s pid=%d run=%s version=%d->%d next=%s->%s token=1 targets=0", history, before["history"], run, old.version, updated.version, old.next, updated.next)
	}
	wait(3)
	require.Equal(t, before, c.PIDs())
}

func checkPausedHandoff(t *testing.T, ctx context.Context, c *cluster.Cluster, api ws.WorkflowServiceClient, ns, frontend, source string, wait func(int64)) {
	t.Helper()
	require.Equal(t, "1", os.Getenv("LIST_ORDINARY_PAUSED"))
	require.True(t, strings.HasPrefix(ns, "evals-migration-"))
	desc, err := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	nsID := desc.GetNamespaceInfo().GetId()
	require.NotEmpty(t, nsID)
	target := cluster.Rust
	if source == cluster.Rust {
		target = cluster.Go
	}
	before := c.PIDs()
	for svc, lang := range map[string]string{"history": source, "frontend": frontend, "matching": cluster.Go} {
		_, err := verifiedExecutable(before[svc], lang)
		require.NoError(t, err)
	}
	type seed struct {
		req *ws.CreateScheduleRequest
		run string
	}
	var seeds []seed
	var gate *pgx.Conn
	if os.Getenv("LIST_PAUSED_PENDING") == "1" {
		require.Equal(t, "1", os.Getenv("LIST_PAUSED_CRASH"))
		require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
		require.Contains(t, []string{cluster.Go, cluster.Rust}, frontend)
		require.Equal(t, "temporal_list_"+frontend, os.Getenv("DBNAME"))
		require.Equal(t, "temporal_visibility_list_"+frontend, os.Getenv("VISIBILITY_DBNAME"))
		cfg, err := pgx.ParseConfig("host=127.0.0.1 port=5432 user=temporal sslmode=disable")
		require.NoError(t, err)
		cfg.Database, cfg.Password = os.Getenv("VISIBILITY_DBNAME"), os.Getenv("SQL_PASSWORD")
		gate, err = pgx.ConnectConfig(ctx, cfg)
		require.NoError(t, err)
		defer gate.Close(ctx)
		// Roll back each attempted publication. Sequence increments survive rollback.
		_, err = gate.Exec(ctx, `CREATE SEQUENCE paused_attempt;
CREATE FUNCTION reject_paused() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM nextval('paused_attempt');
  RAISE EXCEPTION 'disposable paused visibility barrier' USING ERRCODE = '55P03';
END $$;
CREATE TRIGGER paused_gate BEFORE INSERT OR UPDATE ON executions_visibility
FOR EACH ROW EXECUTE FUNCTION reject_paused();`)
		require.NoError(t, err)
	}
	for range 3 {
		id := uuid.NewString()
		if os.Getenv("LIST_PAUSED_ONE_SHARD") == "1" && len(seeds) > 0 {
			// Share the first schedule's checkpoint without changing shard configuration.
			shard := servercommon.WorkflowIDToHistoryShard(nsID, seeds[0].req.ScheduleId, 4)
			for servercommon.WorkflowIDToHistoryShard(nsID, id, 4) != shard {
				id = uuid.NewString()
			}
		}
		req := pausedListRequest(ns, id, &tq.TaskQueue{Name: "unpolled-" + uuid.NewString()})
		r, err := api.CreateSchedule(ctx, req)
		require.NoError(t, err)
		require.Equal(t, []byte{1, 0, 0, 0, 0, 0, 0, 0}, r.ConflictToken)
		seeds = append(seeds, seed{req, listChasmRoot(t, ctx, nsID, req.ScheduleId)})
	}
	if gate == nil {
		wait(3)
	} else {
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			var attempted bool
			require.NoError(check, gate.QueryRow(ctx, "SELECT is_called FROM paused_attempt").Scan(&attempted))
			require.True(check, attempted)
		}, 45*time.Second, 250*time.Millisecond)
		wait(0)
	}
	original := map[string]*ws.DescribeScheduleResponse{}
	crash := os.Getenv("LIST_PAUSED_CRASH") == "1"
	preack := os.Getenv("LIST_PAUSED_PREACK") == "1"
	var verifyReplay func(int)
	var crashInGap func(*cluster.Cluster)
	var checkpoint func(context.Context, int)
	for _, owner := range []string{source, target} {
		if owner == target {
			if crash {
				if preack {
					runs := map[string]string{}
					for _, s := range seeds {
						runs[s.req.ScheduleId] = s.run
					}
					verifyReplay, crashInGap, checkpoint = pausedCommitObserver(t, ctx, nsID, frontend, runs, before["history"], api, ns, original)
				}
				require.NoError(t, c.CrashService("history"))
				require.NotContains(t, c.PIDs(), "history")
				if preack {
					verifyReplay(0)
				}
				for _, s := range seeds {
					checkPausedWithoutOwner(t, ctx, nsID, s.req.ScheduleId, s.run, original[s.req.ScheduleId])
				}
				if gate != nil {
					var count int
					require.NoError(t, gate.QueryRow(ctx, "SELECT count(*) FROM executions_visibility").Scan(&count))
					require.Zero(t, count)
					store := pausedObserver(t, ctx)
					defer store.Close(ctx)
					rows, err := store.Query(ctx, "SELECT task_id,data FROM visibility_tasks")
					require.NoError(t, err)
					defer rows.Close()
					pending := map[string]string{}
					for rows.Next() {
						var key int64
						var data []byte
						require.NoError(t, rows.Scan(&key, &data))
						var task persistence.VisibilityTaskInfo
						require.NoError(t, proto.Unmarshal(data, &task))
						if task.NamespaceId != nsID {
							continue
						}
						require.Positive(t, key)
						require.Equal(t, key, task.TaskId)
						info := task.GetChasmTaskInfo()
						require.Equal(t, farm.Fingerprint32([]byte("scheduler.scheduler")), info.GetArchetypeId())
						require.Equal(t, farm.Fingerprint32([]byte("core.visTask")), info.GetTypeId())
						pending[task.WorkflowId] = task.RunId
					}
					require.NoError(t, rows.Err())
					for _, s := range seeds {
						require.Equal(t, s.run, pending[s.req.ScheduleId])
					}
					t.Logf("owner absent visibility=0 pending=%v", pending)
					_, err = gate.Exec(ctx, "DROP TRIGGER paused_gate ON executions_visibility")
					require.NoError(t, err)
				}
				require.NoError(t, c.StartStoppedHistory(ctx, target))
			} else {
				require.NoError(t, c.SwapHistory(ctx, target))
			}
			after := c.PIDs()
			require.NotEqual(t, before["history"], after["history"])
			require.Equal(t, before["matching"], after["matching"])
			require.Equal(t, before["frontend"], after["frontend"])
			if preack {
				verifyReplay(after["history"])
			}
		}
		var reread []func()
		for i, s := range seeds {
			id := s.req.ScheduleId
			require.Equal(t, s.run, listChasmRoot(t, ctx, nsID, id))
			read := func(first bool) *ws.DescribeScheduleResponse {
				t.Helper()
				req := &ws.DescribeScheduleRequest{Namespace: ns, ScheduleId: id}
				deadline := time.Now().Add(8 * time.Second)
				d, err := api.DescribeSchedule(ctx, req)
				for first && err != nil && serviceerror.ToStatus(err).Code() == codes.Unavailable &&
					strings.Contains(err.Error(), "127.0.0.1:7234: connect: connection refused") && time.Now().Before(deadline) {
					t.Logf("waiting for stale History connection: %v", err)
					time.Sleep(200 * time.Millisecond)
					d, err = api.DescribeSchedule(ctx, req)
				}
				require.NoError(t, err)
				require.True(t, d.GetSchedule().GetState().GetPaused())
				require.Zero(t, d.GetInfo().GetActionCount())
				checkOrdinaryPaused(t, ctx, nsID, id, d)
				d.Info.StateSizeBytes = 0 // Physical encoding size is implementation-specific.
				return d
			}
			d := read(owner == target && i == 0)
			if owner == target {
				reread = append(reread, func() {
					require.True(t, proto.Equal(original[id], read(i == 0)), "changed after second crash for %s", id)
				})
			}
			if owner == source {
				original[id] = d
			} else {
				require.True(t, proto.Equal(original[id], d), "before=%v after=%v", original[id], d)
			}
			replay, err := api.CreateSchedule(ctx, s.req)
			require.NoError(t, err)
			require.Equal(t, original[id].ConflictToken, replay.ConflictToken)
			conflict := proto.Clone(s.req).(*ws.CreateScheduleRequest)
			conflict.RequestId = uuid.NewString()
			_, err = api.CreateSchedule(ctx, conflict)
			require.Error(t, err)
			require.Equal(t, codes.AlreadyExists, serviceerror.ToStatus(err).Code())
			require.Equal(t, fmt.Sprintf("schedule %q is already registered", id), serviceerror.ToStatus(err).Message())
			require.Equal(t, s.run, listChasmRoot(t, ctx, nsID, id))
			require.True(t, proto.Equal(original[id], read(false)), "describe changed after replay or conflict for %s", id)
			t.Logf("paused owner=%s id=%s run=%s describe=stable replay=ok conflict=AlreadyExists token=1 targets=0", owner, id, s.run)
		}
		if gate != nil && owner == source {
			wait(0)
			continue
		}
		wait(3)
		if preack && owner == target {
			verifyReplay(c.PIDs()["history"])
			t.Log("paused preack replay rows=3 unchanged")
			if os.Getenv("LIST_PAUSED_CHECKPOINT") == "1" {
				pid := c.PIDs()["history"]
				if os.Getenv("LIST_PAUSED_SECOND_CRASH") == "1" {
					crashInGap(c)
					require.NoError(t, c.StartStoppedHistory(ctx, target))
					recovered := c.PIDs()
					require.NotEqual(t, pid, recovered["history"])
					require.NotEqual(t, before["history"], recovered["history"])
					require.Equal(t, before["frontend"], recovered["frontend"])
					require.Equal(t, before["matching"], recovered["matching"])
					pid = recovered["history"]
					_, err := verifiedExecutable(pid, target)
					require.NoError(t, err)
					for _, read := range reread {
						read()
					}
					wait(3)
				}
				observe, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
				defer cancel()
				checkpoint(observe, pid)
				require.Equal(t, pid, c.PIDs()["history"])
				if os.Getenv("LIST_PAUSED_CRASH_HOUR") == "1" {
					t.Log("hour boundary old=3 fresh=3 acknowledged removed targets=0")
				} else {
					t.Log("paused checkpoint acked=3 removed=3 unchanged targets=0")
				}
			}
		}
		if gate != nil {
			for _, s := range seeds {
				var count int
				require.NoError(t, gate.QueryRow(ctx, "SELECT count(*) FROM executions_visibility WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3 AND close_time IS NULL", nsID, s.req.ScheduleId, s.run).Scan(&count))
				require.Equal(t, 1, count)
			}
			t.Log("paused publication recovered rows=3")
		}
	}
	t.Logf("verified paused handoff frontend=%s from=%s to=%s roots=3 crash=%t", frontend, source, target, crash)
}

func pausedCommitObserver(t *testing.T, ctx context.Context, nsID, frontend string, runs map[string]string, source int, api ws.WorkflowServiceClient, ns string, descriptions map[string]*ws.DescribeScheduleResponse) (func(int), func(*cluster.Cluster), func(context.Context, int)) {
	t.Helper()
	require.Len(t, runs, 3)
	require.Equal(t, "temporal_list_"+frontend, os.Getenv("DBNAME"))
	require.Equal(t, "temporal_visibility_list_"+frontend, os.Getenv("VISIBILITY_DBNAME"))
	store := pausedObserver(t, ctx)
	cfg := store.Config()
	cfg.Database = os.Getenv("VISIBILITY_DBNAME")
	vis, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		vis.Close(context.Background())
		store.Close(context.Background())
	})
	tasks := map[string]visibilityCheckpointTask{}
	for id, run := range runs {
		var key int64
		require.NoError(t, vis.QueryRow(ctx, "SELECT _version FROM executions_visibility WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3 AND close_time IS NULL", nsID, id, run).Scan(&key))
		require.Positive(t, key)
		var shard int32
		var data []byte
		rows, err := store.Query(ctx, "SELECT shard_id,data FROM visibility_tasks WHERE task_id=$1", key)
		require.NoError(t, err)
		for rows.Next() {
			require.NoError(t, rows.Scan(&shard, &data))
			var task persistence.VisibilityTaskInfo
			require.NoError(t, proto.Unmarshal(data, &task))
			if task.RunId != run {
				continue
			}
			require.Equal(t, nsID, task.NamespaceId)
			require.Equal(t, id, task.WorkflowId)
			require.Equal(t, key, task.TaskId)
			if os.Getenv("LIST_PAUSED_ONE_SHARD") == "1" {
				require.Equal(t, servercommon.WorkflowIDToHistoryShard(nsID, id, 4), shard)
			}
			info := task.GetChasmTaskInfo()
			require.Equal(t, farm.Fingerprint32([]byte("scheduler.scheduler")), info.GetArchetypeId())
			require.Equal(t, farm.Fingerprint32([]byte("core.visTask")), info.GetTypeId())
			tasks[run] = visibilityCheckpointTask{shard, &task}
		}
		require.NoError(t, rows.Err())
	}
	require.Len(t, tasks, 3)
	snapshot := func(ctx context.Context) string {
		var records string
		var count int
		require.NoError(t, vis.QueryRow(ctx, "SELECT count(*), jsonb_agg(jsonb_build_array(v, v.xmin::text, v.ctid::text) ORDER BY run_id)::text FROM executions_visibility v").Scan(&count, &records))
		require.Equal(t, 3, count)
		return records
	}
	original := snapshot(ctx)
	check := func(pid int) {
		t.Helper()
		for run, task := range tasks {
			if pid == 0 {
				acked, present, high := task.observe(t, ctx, store)
				require.False(t, acked)
				require.True(t, present)
				t.Logf("owner absent run=%s task=%d high=%d acked=false present=true", run, task.task.TaskId, high)
				continue
			}
			path := filepath.Join(os.Getenv("EVAL_VISIBILITY_ACK_DIR"), fmt.Sprintf("%d-%s-%d", pid, run, task.task.TaskId))
			require.EventuallyWithT(t, func(check *assert.CollectT) {
				data, err := os.ReadFile(path)
				require.NoError(check, err)
				require.Equal(check, "committed", string(data))
			}, 45*time.Second, 250*time.Millisecond)
			t.Logf("visibility success pid=%d run=%s task=%d", pid, run, task.task.TaskId)
		}
		require.Equal(t, original, snapshot(ctx))
	}
	check(source)
	crashInGap := func(c *cluster.Cluster) {
		t.Helper()
		gap := waitVisibilityCleanupGap(t, ctx, store, tasks, 3)
		require.Len(t, gap, 3)
		require.NoError(t, c.CrashService("history"))
		require.NotContains(t, c.PIDs(), "history")
		for run, task := range tasks {
			acked, present, high := task.observe(t, ctx, store)
			require.False(t, present)
			require.False(t, acked)
			t.Logf("second crash run=%s shard=%d task=%d high=%d acked=false present=false", run, task.shard, task.task.TaskId, high)
		}
		require.Equal(t, original, snapshot(ctx))
	}
	return check, crashInGap, func(observe context.Context, pid int) {
		expected := original
		if os.Getenv("LIST_PAUSED_CRASH_HOUR") == "1" {
			require.Equal(t, "1", os.Getenv("LIST_PAUSED_SECOND_CRASH"))
			boundary := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
			early := boundary.Add(-5 * time.Second)
			require.Less(t, time.Until(boundary), 3*time.Minute)
			require.True(t, time.Now().Before(early))
			time.Sleep(time.Until(early))
			require.Equal(t, original, snapshot(observe))
			fresh := observePausedTick(t, ctx, store, vis, nsID, runs, tasks, pid, boundary, api, ns, descriptions)
			expected = snapshot(observe)
			waitVisibilityCheckpoint(t, observe, store, fresh, 3)
			for run, task := range tasks {
				_, err := os.Stat(filepath.Join(os.Getenv("EVAL_VISIBILITY_ACK_DIR"), fmt.Sprintf("%d-%s-%d", pid, run, task.task.TaskId)))
				require.ErrorIs(t, err, os.ErrNotExist)
			}
		}
		waitVisibilityCheckpoint(t, observe, store, tasks, 3)
		require.Equal(t, expected, snapshot(observe))
		for id, run := range runs {
			require.Equal(t, run, listChasmRoot(t, observe, nsID, id))
			var targets int
			require.NoError(t, store.QueryRow(observe, "SELECT count(*) FROM executions WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2", nsID, id+"-target").Scan(&targets))
			require.Zero(t, targets)
		}
	}
}

func observePausedTick(t *testing.T, ctx context.Context, store, vis *pgx.Conn, nsID string, runs map[string]string, tasks map[string]visibilityCheckpointTask, pid int, boundary time.Time, api ws.WorkflowServiceClient, ns string, descriptions map[string]*ws.DescribeScheduleResponse) map[string]visibilityCheckpointTask {
	t.Helper()
	type projection struct {
		version int64
		next    string
		xmin    string
		memo    []byte
	}
	read := func(id string) projection {
		t.Helper()
		var r projection
		require.NoError(t, vis.QueryRow(ctx, `SELECT _version, search_attributes->>'TemporalDatetime01', xmin::text, memo
FROM executions_visibility WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3
AND close_time IS NULL AND (search_attributes->>'TemporalSchedulePaused')::boolean`, nsID, id, runs[id]).Scan(&r.version, &r.next, &r.xmin, &r.memo))
		return r
	}
	old := map[string]projection{}
	for id, run := range runs {
		old[id] = read(id)
		require.Equal(t, tasks[run].task.TaskId, old[id].version)
		require.Equal(t, boundary.Format(time.RFC3339), old[id].next)
	}
	require.True(t, time.Now().Before(boundary))
	time.Sleep(time.Until(boundary))
	deadline := boundary.Add(45 * time.Second)
	fresh := map[string]visibilityCheckpointTask{}
	for id, run := range runs {
		r := read(id)
		for r.version == old[id].version && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
			r = read(id)
		}
		require.Greater(t, r.version, old[id].version)
		require.NotEqual(t, old[id].xmin, r.xmin)
		require.NotEqual(t, old[id].memo, r.memo)
		require.Equal(t, boundary.Add(time.Hour).Format(time.RFC3339), r.next)
		shard := tasks[run].shard
		var data []byte
		require.NoError(t, store.QueryRow(ctx, "SELECT data FROM visibility_tasks WHERE shard_id=$1 AND task_id=$2", shard, r.version).Scan(&data))
		var task persistence.VisibilityTaskInfo
		require.NoError(t, proto.Unmarshal(data, &task))
		require.Equal(t, run, task.RunId)
		require.Equal(t, nsID, task.NamespaceId)
		require.Equal(t, id, task.WorkflowId)
		require.Equal(t, r.version, task.TaskId)
		info := task.GetChasmTaskInfo()
		require.Equal(t, farm.Fingerprint32([]byte("scheduler.scheduler")), info.GetArchetypeId())
		require.Equal(t, farm.Fingerprint32([]byte("core.visTask")), info.GetTypeId())
		fresh[run] = visibilityCheckpointTask{shard, &task}
		path := filepath.Join(os.Getenv("EVAL_VISIBILITY_ACK_DIR"), fmt.Sprintf("%d-%s-%d", pid, run, r.version))
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			marker, err := os.ReadFile(path)
			require.NoError(check, err)
			require.Equal(check, "committed", string(marker))
		}, 5*time.Second, 50*time.Millisecond)
		d, err := api.DescribeSchedule(ctx, &ws.DescribeScheduleRequest{Namespace: ns, ScheduleId: id})
		require.NoError(t, err)
		require.True(t, proto.Equal(descriptions[id].Schedule, d.Schedule))
		require.True(t, proto.Equal(descriptions[id].Info.CreateTime, d.Info.CreateTime))
		require.Equal(t, descriptions[id].ConflictToken, d.ConflictToken)
		require.Zero(t, d.Info.ActionCount)
		require.Empty(t, d.Info.RunningWorkflows)
		require.Len(t, d.Info.FutureActionTimes, 10)
		for i, at := range d.Info.FutureActionTimes {
			require.Equal(t, boundary.Add(time.Duration(i+1)*time.Hour), at.AsTime())
		}
		t.Logf("fresh hourly task pid=%d run=%s shard=%d old=%d new=%d next=%s->%s token=1", pid, run, shard, old[id].version, r.version, old[id].next, r.next)
	}
	return fresh
}

func checkPausedWithoutOwner(t *testing.T, ctx context.Context, nsID, id, run string, original *ws.DescribeScheduleResponse) {
	t.Helper()
	require.Equal(t, run, listChasmRoot(t, ctx, nsID, id))
	conn := pausedObserver(t, ctx)
	defer conn.Close(ctx)
	var data []byte
	var targets int
	err := conn.QueryRow(ctx, `SELECT c.data, (SELECT count(*) FROM executions e
  WHERE e.namespace_id=c.namespace_id AND e.workflow_id=$2 || '-target')
FROM chasm_node_maps c WHERE c.namespace_id=uuid_send($1::text::uuid)
  AND c.workflow_id=$2 AND c.run_id=uuid_send($3::text::uuid) AND octet_length(c.chasm_path)=0`, nsID, id, run).Scan(&data, &targets)
	require.NoError(t, err)
	require.Zero(t, targets)
	var root schedulerpb.SchedulerState
	require.NoError(t, proto.Unmarshal(data, &root))
	require.Equal(t, nsID, root.NamespaceId)
	require.Equal(t, id, root.ScheduleId)
	require.Equal(t, int64(1), root.ConflictToken)
	require.False(t, root.Sentinel || root.Closed)
	require.True(t, root.GetSchedule().GetState().GetPaused())
	require.True(t, proto.Equal(original.Schedule.Action, root.GetSchedule().GetAction()))
	require.True(t, proto.Equal(original.Info.CreateTime, root.GetInfo().GetCreateTime()))
	require.Zero(t, root.GetInfo().GetActionCount())
	require.Empty(t, root.GetInfo().GetRunningWorkflows())
	t.Logf("owner absent id=%s run=%s paused=true token=1 targets=0", id, run)
}

func pausedObserver(t *testing.T, ctx context.Context) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig("host=127.0.0.1 port=5432 user=temporal sslmode=disable")
	require.NoError(t, err)
	cfg.Database, cfg.Password = os.Getenv("DBNAME"), os.Getenv("SQL_PASSWORD")
	cfg.RuntimeParams["default_transaction_read_only"] = "on"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	return conn
}

func checkOrdinaryPaused(t *testing.T, ctx context.Context, nsID, id string, d *ws.DescribeScheduleResponse) {
	t.Helper()
	require.False(t, strings.HasPrefix(id, "eval-paused-"))
	require.Equal(t, []byte{1, 0, 0, 0, 0, 0, 0, 0}, d.ConflictToken)
	require.Equal(t, id+"-target", d.Schedule.GetAction().GetStartWorkflow().GetWorkflowId())
	require.Equal(t, enums.SCHEDULE_OVERLAP_POLICY_SKIP, d.Schedule.GetPolicies().GetOverlapPolicy())
	require.Equal(t, 365*24*time.Hour, d.Schedule.GetPolicies().GetCatchupWindow().AsDuration())
	require.Empty(t, d.Info.RunningWorkflows)
	require.Positive(t, d.Info.StateSizeBytes)
	require.NotNil(t, d.Info.CreateTime)
	require.Len(t, d.Info.FutureActionTimes, 10)
	for i, at := range d.Info.FutureActionTimes {
		require.Equal(t, d.Info.CreateTime.AsTime().Truncate(time.Hour).Add(time.Duration(i+1)*time.Hour), at.AsTime())
	}
	conn := pausedObserver(t, ctx)
	defer conn.Close(ctx)
	var targets int
	require.NoError(t, conn.QueryRow(ctx, "SELECT count(*) FROM executions WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2", nsID, id+"-target").Scan(&targets))
	require.Zero(t, targets)
	t.Logf("ordinary paused id=%s token=1 future=10 targets=0", id)
}

// Only the disposable seed driver closes its own records. The migration
// Workers never receive a write capability.
func checkListActivityLifecycle(t *testing.T, ctx context.Context, api ws.WorkflowServiceClient, ns string, seeds map[string]string, swap func()) {
	t.Helper()
	require.True(t, strings.HasPrefix(ns, "evals-migration-"))
	require.Len(t, seeds, 3)
	want := map[string]enums.ActivityExecutionStatus{}
	var ids []string
	for id := range seeds {
		ids = append(ids, id)
		want[id] = enums.ACTIVITY_EXECUTION_STATUS_RUNNING
	}
	times := map[string][2]time.Time{}
	check := func() {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			res, err := api.ListActivityExecutions(ctx, &ws.ListActivityExecutionsRequest{
				Namespace: ns, Query: "ActivityType = 'UnpolledListSeed'", PageSize: 10,
			})
			require.NoError(c, err)
			require.Empty(c, res.NextPageToken)
			require.Len(c, res.Executions, len(seeds))
			seen := map[string]enums.ActivityExecutionStatus{}
			for _, a := range res.Executions {
				require.Equal(c, seeds[a.ActivityId], a.RunId)
				require.Equal(c, "UnpolledListSeed", a.ActivityType.GetName())
				require.True(c, strings.HasPrefix(a.TaskQueue, "unpolled-"), "%q", a.TaskQueue)
				require.NotNil(c, a.ScheduleTime)
				require.NotNil(c, a.ExecutionTime)
				stamp := [2]time.Time{a.ScheduleTime.AsTime(), a.ExecutionTime.AsTime()}
				require.False(c, stamp[1].Before(stamp[0]))
				if previous, ok := times[a.ActivityId]; ok {
					require.Equal(c, previous, stamp)
				} else {
					times[a.ActivityId] = stamp
				}
				if a.CloseTime != nil {
					require.False(c, a.CloseTime.AsTime().Before(stamp[1]))
				}
				require.Equal(c, want[a.ActivityId] == enums.ACTIVITY_EXECUTION_STATUS_RUNNING, a.CloseTime == nil)
				seen[a.ActivityId] = a.Status
			}
			require.Equal(c, want, seen)
		}, 45*time.Second, 250*time.Millisecond)
	}
	check()
	if swap != nil {
		swap()
		check()
		t.Log("pre-replacement records retained their identities and timestamps")
		fresh := seedListChasm(t, ctx, api, ns, "activity")
		require.Len(t, fresh, 3)
		for id, run := range fresh {
			require.NotContains(t, seeds, id)
			seeds[id] = run
			want[id] = enums.ACTIVITY_EXECUTION_STATUS_RUNNING
			ids = append(ids, id)
		}
		check()
	}
	for i := 0; i < len(ids); i += 3 {
		_, err := api.TerminateActivityExecution(ctx, &ws.TerminateActivityExecutionRequest{
			Namespace: ns, ActivityId: ids[i], RunId: seeds[ids[i]], RequestId: uuid.NewString(), Reason: "disposable listing test",
		})
		require.NoError(t, err)
		want[ids[i]] = enums.ACTIVITY_EXECUTION_STATUS_TERMINATED
		_, err = api.RequestCancelActivityExecution(ctx, &ws.RequestCancelActivityExecutionRequest{
			Namespace: ns, ActivityId: ids[i+1], RunId: seeds[ids[i+1]], RequestId: uuid.NewString(), Reason: "disposable listing test",
		})
		require.NoError(t, err)
		want[ids[i+1]] = enums.ACTIVITY_EXECUTION_STATUS_CANCELED
		check()
		t.Logf("verified standalone lifecycle frontend=%s history=%s running=1 canceled=1 terminated=1 batch=%d", os.Getenv("LIST_FRONTEND"), os.Getenv("LIST_HISTORY"), i/3)
	}
}
