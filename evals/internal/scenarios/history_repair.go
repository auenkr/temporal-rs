package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	enums "go.temporal.io/server/api/enums/v1"
	historypb "go.temporal.io/server/api/history/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Only the disposable PostgreSQL handoff fixture uses this independent read path.
func repairRows(ctx context.Context, ns string, run client.WorkflowRun, sql string) (string, error) {
	return executionRows(ctx, ns, run.GetID(), run.GetRunID(), sql)
}

func executionRows(ctx context.Context, ns, wid, rid, sql string) (string, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", " ", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+wid, "-v", "rid="+rid)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(sql)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("repair rows: %w (%s)", err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

type repairRow struct {
	shard         int32
	version, next int64
	info          *p.WorkflowExecutionInfo
}

func readRepair(ctx context.Context, ns string, run client.WorkflowRun) (repairRow, error) {
	var row repairRow
	out, err := repairRows(ctx, ns, run, `SELECT shard_id,db_record_version,next_event_id,encode(data,'hex') FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);`)
	if err != nil {
		return row, err
	}
	var raw string
	if _, err := fmt.Sscan(out, &row.shard, &row.version, &row.next, &raw); err != nil {
		return row, err
	}
	data, err := hex.DecodeString(raw)
	if err != nil {
		return row, err
	}
	row.info = new(p.WorkflowExecutionInfo)
	return row, proto.Unmarshal(data, row.info)
}

func historyRepair(ctx context.Context, env *Env, svc h.HistoryServiceClient, ns string, closed client.WorkflowRun) error {
	for _, id := range []string{"", ns} {
		ex := &commonpb.WorkflowExecution{WorkflowId: closed.GetID(), RunId: "bad"}
		_, err := svc.RebuildMutableState(ctx, &h.RebuildMutableStateRequest{NamespaceId: id, Execution: ex})
		if status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("invalid rebuild: %v", err)
		}
		_, err = svc.GenerateLastHistoryReplicationTasks(ctx, &h.GenerateLastHistoryReplicationTasksRequest{NamespaceId: id, Execution: ex})
		if status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("invalid migration: %v", err)
		}
	}
	if err := syncLimiter(ctx, svc, ns, closed); err != nil {
		return fmt.Errorf("limiter sync: %w", err)
	}
	if err := exerciseRepair(ctx, svc, ns, closed, true); err != nil {
		return fmt.Errorf("completed repair: %w", err)
	}
	open, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: "repair-" + uuid.NewString(), WorkflowRunTimeout: time.Hour}, completeWorkflow, uuid.NewString())
	if err != nil {
		return err
	}
	if err := exerciseRepair(ctx, svc, ns, open, false); err != nil {
		return fmt.Errorf("open repair: %w", err)
	}
	return env.Client.TerminateWorkflow(ctx, open.GetID(), open.GetRunID(), "repair fixture complete")
}

func exerciseRepair(ctx context.Context, svc h.HistoryServiceClient, ns string, run client.WorkflowRun, closed bool) error {
	before, err := readRepair(ctx, ns, run)
	if err != nil {
		return err
	}
	if err := checkSyncSource(ctx, svc, ns, run, before, closed); err != nil {
		return fmt.Errorf("sync source: %w", err)
	}
	for _, rid := range []string{run.GetRunID(), ""} {
		ex := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: rid}
		if _, err := svc.RebuildMutableState(ctx, &h.RebuildMutableStateRequest{NamespaceId: ns, Execution: ex}); err != nil {
			return fmt.Errorf("rebuild: %w", err)
		}
		after, err := readRepair(ctx, ns, run)
		if err != nil {
			return err
		}
		a, b := before.info, after.info
		if after.version != before.version+1 || after.next != before.next || before.shard != after.shard || a.StateTransitionCount != b.StateTransitionCount || a.LastFirstEventTxnId != b.LastFirstEventTxnId || !proto.Equal(a.StartTime, b.StartTime) || !proto.Equal(a.VersionHistories, b.VersionHistories) || b.MutableStateRebuildTime == nil || !b.MutableStateRebuildTime.AsTime().After(a.MutableStateRebuildTime.AsTime()) {
			return fmt.Errorf("rebuild version %d -> %d next %d -> %d transitions %d -> %d txn %d -> %d start equal %t histories equal %t rebuild %v -> %v", before.version, after.version, before.next, after.next, a.StateTransitionCount, b.StateTransitionCount, a.LastFirstEventTxnId, b.LastFirstEventTxnId, proto.Equal(a.StartTime, b.StartTime), proto.Equal(a.VersionHistories, b.VersionHistories), a.MutableStateRebuildTime, b.MutableStateRebuildTime)
		}
		if !closed && !b.WorkflowRunExpirationTime.AsTime().After(a.WorkflowRunExpirationTime.AsTime()) {
			return fmt.Errorf("run deadline did not advance")
		}
		fmt.Printf("repair closed=%t explicit=%t db=%d next=%d transitions=%d\n", closed, rid != "", after.version, after.next, b.StateTransitionCount)
		before = after
	}
	for range 2 {
		if err := checkMigration(ctx, svc, ns, run, before, closed); err != nil {
			return err
		}
	}
	after, err := readRepair(ctx, ns, run)
	if err != nil {
		return err
	}
	if after.version != before.version || after.next != before.next || !proto.Equal(after.info, before.info) {
		return fmt.Errorf("migration mutated execution")
	}
	return nil
}

func checkMigration(ctx context.Context, svc h.HistoryServiceClient, ns string, run client.WorkflowRun, row repairRow, closed bool) error {
	out, err := repairRows(ctx, ns, run, fmt.Sprintf("SELECT coalesce(max(task_id),0) FROM replication_tasks WHERE shard_id=%d;", row.shard))
	if err != nil {
		return err
	}
	var cursor int64
	if _, err := fmt.Sscan(out, &cursor); err != nil {
		return err
	}
	targets := []string{"repair-a", "repair-b"}
	resp, err := svc.GenerateLastHistoryReplicationTasks(ctx, &h.GenerateLastHistoryReplicationTasksRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}, TargetClusters: targets})
	if err != nil {
		return fmt.Errorf("migration: %w", err)
	}
	out, err = repairRows(ctx, ns, run, fmt.Sprintf("SELECT task_id,encode(data,'hex') FROM replication_tasks WHERE shard_id=%d AND task_id>%d ORDER BY task_id;", row.shard, cursor))
	if err != nil {
		return err
	}
	var tasks []*p.ReplicationTaskInfo
	for _, line := range strings.Split(out, "\n") {
		var id int64
		var raw string
		if _, err := fmt.Sscan(line, &id, &raw); err != nil {
			return fmt.Errorf("read migration after %d: %w", cursor, err)
		}
		data, err := hex.DecodeString(raw)
		if err != nil {
			return err
		}
		t := new(p.ReplicationTaskInfo)
		if err := proto.Unmarshal(data, t); err != nil {
			return err
		}
		if t.RunId != run.GetRunID() {
			continue
		}
		if id <= cursor || t.TaskId != id || t.NamespaceId != ns || t.WorkflowId != run.GetID() {
			return fmt.Errorf("incorrect migration key at %d", id)
		}
		cursor = id
		tasks = append(tasks, t)
	}
	count := row.info.StateTransitionCount
	if closed {
		count = 1
	}
	if len(tasks) == 1 && tasks[0].TaskType == enums.TASK_TYPE_REPLICATION_SYNC_VERSIONED_TRANSITION {
		t := tasks[0]
		hist := row.info.VersionHistories
		branch := hist.Histories[hist.CurrentVersionHistoryIndex]
		transitions := row.info.TransitionHistory
		if !t.IsForceReplication || len(transitions) == 0 || !proto.Equal(t.VersionedTransition, transitions[len(transitions)-1]) || t.FirstEventId != row.info.LastFirstEventId || t.NextEventId != row.next || t.Priority != enums.TASK_PRIORITY_LOW || !slices.Equal(t.TargetClusters, targets) || t.CurrentVersionHistory == nil || len(t.CurrentVersionHistory.BranchToken) != 0 || !slices.EqualFunc(t.CurrentVersionHistory.Items, branch.Items, func(a, b *historypb.VersionHistoryItem) bool { return proto.Equal(a, b) }) {
			return fmt.Errorf("invalid transition envelope")
		}
		tasks = t.TaskEquivalents
		count = 1
	}
	if resp.HistoryLength != row.next-1 || resp.StateTransitionCount != count {
		return fmt.Errorf("migration response %v expected %d/%d", resp, row.next-1, count)
	}
	for _, t := range tasks {
		if t.Priority != enums.TASK_PRIORITY_LOW || !slices.Equal(t.TargetClusters, targets) {
			return fmt.Errorf("migration routing %v %v", t.Priority, t.TargetClusters)
		}
	}
	if closed {
		if len(tasks) != 1 || tasks[0].TaskType != enums.TASK_TYPE_REPLICATION_SYNC_WORKFLOW_STATE || !tasks[0].IsForceReplication {
			return fmt.Errorf("expected forced workflow sync")
		}
	} else if len(tasks) != 2 || tasks[0].TaskType != enums.TASK_TYPE_REPLICATION_HISTORY || tasks[0].FirstEventId != row.info.LastFirstEventId || tasks[0].NextEventId != row.next || tasks[1].TaskType != enums.TASK_TYPE_REPLICATION_SYNC_HSM {
		return fmt.Errorf("expected last history batch and HSM sync")
	}
	fmt.Printf("migration closed=%t cursor=%d equivalents=%d history=%d count=%d\n", closed, cursor, len(tasks), resp.HistoryLength, count)
	return nil
}
