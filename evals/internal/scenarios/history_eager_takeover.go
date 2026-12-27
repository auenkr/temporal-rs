package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	activity "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var HistoryEagerTakeover = Scenario{Name: "history_eager_takeover", Once: true, Run: historyEagerTakeover}

type eagerTimerSwap struct {
	from, to string
	old, due time.Time
}

func historyEagerTakeover(ctx context.Context, env *Env) error {
	owner := os.Getenv("HISTORY_IMPL")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || !((owner == cluster.Go && os.Getenv("DBNAME") == "temporal_baseline") || (owner == cluster.Rust && os.Getenv("DBNAME") == "temporal_rust_history")) {
		return fmt.Errorf("requires disposable paired History databases")
	}
	if _, err := chainSQL(ctx, "", `CREATE TABLE eval_eager_timer (LIKE timer_tasks);
CREATE TABLE eval_eager_roots (rid bytea, body bytea);
CREATE FUNCTION eval_eager_write() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO eval_eager_roots VALUES (NEW.run_id, NEW.data); RETURN NEW; END; $$;
CREATE TRIGGER eval_eager_write AFTER INSERT OR UPDATE ON chasm_node_maps
FOR EACH ROW WHEN (octet_length(NEW.chasm_path)=0) EXECUTE FUNCTION eval_eager_write();`); err != nil {
		return err
	}
	rounds := []eagerTimerSwap{{from: owner, to: cluster.Go}}
	if owner == cluster.Rust {
		rounds = append(rounds, eagerTimerSwap{from: cluster.Go, to: cluster.Rust})
	}
	for _, round := range rounds {
		if err := eagerTimeout(ctx, env, enums.TIMEOUT_TYPE_HEARTBEAT, &round); err != nil {
			return fmt.Errorf("%s to %s: %w", round.from, round.to, err)
		}
	}
	return nil
}

func persistedEagerTimer(ctx context.Context, id, run string, expected time.Time) (time.Time, int64, error) {
	row, err := chainSQL(ctx, run, `SELECT encode(metadata,'hex') FROM chasm_node_maps WHERE run_id=uuid_send(:'wid'::uuid) AND octet_length(chasm_path)=0;`)
	if err != nil {
		return time.Time{}, 0, err
	}
	data, err := hex.DecodeString(row)
	var meta persistence.ChasmNodeMetadata
	if err != nil || proto.Unmarshal(data, &meta) != nil || meta.GetComponentAttributes().GetTypeId() != chasm.GenerateTypeID("activity.activity") {
		return time.Time{}, 0, fmt.Errorf("missing persisted activity metadata")
	}
	var due time.Time
	for _, logical := range meta.GetComponentAttributes().GetPureTasks() {
		if logical.TypeId != chasm.GenerateTypeID("activity.heartbeatTimer") {
			continue
		}
		var timer activity.HeartbeatTimeoutTask
		if proto.Unmarshal(logical.GetData().GetData(), &timer) != nil || timer.Stamp <= 0 || !due.IsZero() || logical.PhysicalTaskStatus != 1 {
			return time.Time{}, 0, fmt.Errorf("invalid, duplicate or unarmed logical heartbeat timer")
		}
		due = logical.ScheduledTime.AsTime()
	}
	if due.Before(expected.Add(-time.Millisecond)) || due.After(expected.Add(time.Second)) {
		return time.Time{}, 0, fmt.Errorf("logical heartbeat due %s want %s", due, expected)
	}
	rows, err := chainSQL(ctx, run, timersInQueue)
	if err != nil {
		return time.Time{}, 0, err
	}
	var taskID int64
	for _, raw := range strings.Fields(rows) {
		blob, err := hex.DecodeString(raw)
		var task persistence.TimerTaskInfo
		if err != nil || proto.Unmarshal(blob, &task) != nil {
			return time.Time{}, 0, fmt.Errorf("invalid physical timer")
		}
		if task.TaskType != serverenums.TASK_TYPE_CHASM_PURE || task.VisibilityTime.AsTime().UnixMilli() != due.UnixMilli()+1 {
			continue
		}
		if task.RunId != run || task.WorkflowId != id || task.GetChasmTaskInfo().GetArchetypeId() != chasm.GenerateTypeID("activity.activity") || task.TaskId <= 0 || taskID != 0 {
			return time.Time{}, 0, fmt.Errorf("invalid or duplicate physical heartbeat timer")
		}
		taskID = task.TaskId
	}
	if taskID == 0 {
		return time.Time{}, 0, fmt.Errorf("no physical heartbeat timer for %s", due)
	}
	return due, taskID, nil
}

func (swap *eagerTimerSwap) capture(ctx context.Context, id, run string, expected time.Time) error {
	due, taskID, err := persistedEagerTimer(ctx, id, run, expected)
	if err != nil {
		return fmt.Errorf("initial timer: %w", err)
	}
	swap.old = due
	rows, err := chainSQL(ctx, run, fmt.Sprintf(`TRUNCATE eval_eager_timer;
INSERT INTO eval_eager_timer SELECT * FROM timer_tasks WHERE task_id=%d AND position(convert_to(:'wid','UTF8') IN data)>0;
SELECT count(*) FROM eval_eager_timer;`, taskID))
	if err != nil || rows != "1" {
		return fmt.Errorf("saved obsolete timers=%s: %v", rows, err)
	}
	return nil
}

func (swap *eagerTimerSwap) takeover(ctx context.Context, env *Env, query *wf.DescribeActivityExecutionRequest, beat *wf.DescribeActivityExecutionResponse, expected time.Time) error {
	due, _, err := persistedEagerTimer(ctx, query.ActivityId, query.RunId, expected)
	if err != nil || due.Sub(swap.old) < 10*time.Second {
		return fmt.Errorf("renewed timer %s original %s: %v", due, swap.old, err)
	}
	swap.due = due
	pid := env.Cluster.PIDs()["history"]
	if err := env.Cluster.StopService("history"); err != nil {
		return err
	}
	rows, err := chainSQL(ctx, query.RunId, `INSERT INTO timer_tasks SELECT * FROM eval_eager_timer ON CONFLICT DO NOTHING;
SELECT count(*) FROM timer_tasks t JOIN eval_eager_timer o USING(shard_id,visibility_timestamp,task_id,data,data_encoding);`)
	if err != nil || rows != "1" {
		return fmt.Errorf("obsolete wake not present: %s %v", rows, err)
	}
	if err := env.Cluster.StartStoppedHistory(ctx, swap.to); err != nil {
		return err
	}
	if pid == env.Cluster.PIDs()["history"] || !time.Now().Before(swap.old) {
		return fmt.Errorf("replacement missed original deadline %s", swap.old)
	}
	check := func() error {
		desc, err := env.Client.WorkflowService().DescribeActivityExecution(ctx, query)
		info := desc.GetInfo()
		if err != nil || info.GetRunId() != query.RunId || info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || info.GetAttempt() != 1 || info.GetTotalHeartbeatCount() != 1 || !proto.Equal(info.GetLastHeartbeatTime(), beat.Info.LastHeartbeatTime) || !proto.Equal(info.GetHeartbeatDetails(), beat.Info.HeartbeatDetails) || info.GetCloseTime() != nil {
			return fmt.Errorf("takeover status=%s heartbeat=%d: %v", info.GetStatus(), info.GetTotalHeartbeatCount(), err)
		}
		return nil
	}
	if err := eventually(ctx, 8*time.Second, check); err != nil {
		return err
	}
	if !time.Now().Before(swap.old) {
		return fmt.Errorf("checkpoint not observed before original deadline %s", swap.old)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Until(swap.old.Add(3 * time.Second))):
	}
	if !time.Now().Before(due) {
		return fmt.Errorf("missed stale wake observation window")
	}
	return check()
}

func (swap *eagerTimerSwap) verify(ctx context.Context, run string, closed time.Time) error {
	if closed.Before(swap.due.Add(-time.Millisecond)) {
		return fmt.Errorf("premature close at %s for renewal %s", closed, swap.due)
	}
	rows, err := chainSQL(ctx, run, `SELECT encode(body,'hex') FROM eval_eager_roots WHERE rid=uuid_send(:'wid'::uuid);`)
	if err != nil {
		return err
	}
	terminal := 0
	for _, raw := range strings.Fields(rows) {
		data, err := hex.DecodeString(raw)
		var root activity.ActivityState
		if err != nil || proto.Unmarshal(data, &root) != nil {
			return fmt.Errorf("invalid persisted root")
		}
		switch root.Status {
		case activity.ACTIVITY_EXECUTION_STATUS_STARTED:
		case activity.ACTIVITY_EXECUTION_STATUS_TIMED_OUT:
			terminal++
		default:
			return fmt.Errorf("unexpected root status %s", root.Status)
		}
	}
	if terminal != 1 {
		return fmt.Errorf("persisted terminal root writes=%d", terminal)
	}
	fmt.Printf("eager takeover=%s->%s obsolete=running renewed=Heartbeat terminal=1 attempt=1 stale=NotFound\n", swap.from, swap.to)
	return nil
}
