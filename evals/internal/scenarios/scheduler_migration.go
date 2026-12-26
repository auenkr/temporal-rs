package scenarios

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func SchedulerMigration(original string) Scenario {
	return schedulerScenario(original, "scheduler_migration")
}

// The schedule workflow ID may have a timestamp suffix. Query authoritative
// executions as well as the asynchronously updated public schedule listing.
func migrationRows(ctx context.Context, ns, id string) (string, *schedulerpb.SchedulerState, error) {
	return schedulerRoot(ctx, ns, id, false)
}

// Paused migration must also detect unintended targets. Active trials count those separately.
func schedulerRoot(ctx context.Context, ns, id string, exact bool) (string, *schedulerpb.SchedulerState, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", "|", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	query := `SELECT e.workflow_id,encode(e.run_id,'hex'),encode(c.data,'hex') FROM executions e LEFT JOIN chasm_node_maps c ON e.shard_id=c.shard_id AND e.namespace_id=c.namespace_id AND e.workflow_id=c.workflow_id AND e.run_id=c.run_id AND octet_length(c.chasm_path)=0 WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND starts_with(e.workflow_id,:'wid');`
	if exact {
		query = strings.Replace(query, "starts_with(e.workflow_id,:'wid')", "e.workflow_id=:'wid'", 1)
	}
	cmd.Stdin = strings.NewReader(query)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", nil, fmt.Errorf("inspect migrations: %w %s", err, out)
	}
	if len(out) == 0 {
		return "", nil, nil
	}
	fields := strings.Split(strings.TrimSpace(string(out)), "|")
	if len(fields) != 3 || fields[0] != id {
		return "", nil, fmt.Errorf("unexpected schedule or workflow executions: %.400s", out)
	}
	data, err := hex.DecodeString(fields[2])
	if err != nil {
		return "", nil, err
	}
	s := &schedulerpb.SchedulerState{}
	if err := proto.Unmarshal(data, s); err != nil {
		return "", nil, err
	}
	return fields[1], s, nil
}

func checkPausedMigration(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, req *schedulerpb.CreateFromMigrationStateRequest, describe *schedulerpb.DescribeScheduleRequest, interval time.Duration) error {
	s := req.State.SchedulerState
	s.Namespace = "old-namespace"
	s.ConflictToken = 37
	req.State.Memo = map[string]*commonpb.Payload{"team": scheduleUserMemo()}
	id, ns := s.ScheduleId, req.NamespaceId
	var runID string
	for phase, owner := range []string{original, original, cluster.Go} {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if phase == 0 {
				if owner == cluster.Rust {
					for _, change := range []string{"active", "pending", "running", "cancel", "terminate", "backfill", "reverse"} {
						bad := proto.Clone(req).(*schedulerpb.CreateFromMigrationStateRequest)
						i := bad.State.InvokerState
						switch change {
						case "active":
							bad.State.SchedulerState.Schedule.State.Paused = false
						case "pending":
							i.BufferedStarts = []*schedulespb.BufferedStart{{RequestId: "pending", Attempt: 1}}
						case "running":
							i.BufferedStarts = []*schedulespb.BufferedStart{{RequestId: "running", Attempt: 1, RunId: "running", HasCallback: true}}
						case "cancel":
							i.CancelWorkflows = []*commonpb.WorkflowExecution{{WorkflowId: "cancel"}}
						case "terminate":
							i.TerminateWorkflows = []*commonpb.WorkflowExecution{{WorkflowId: "terminate"}}
						case "backfill":
							bad.State.Backfillers = map[string]*schedulerpb.BackfillerState{"one": {BackfillId: "one"}}
						case "reverse":
							bad.State.SchedulerState.WorkflowMigration = &schedulerpb.WorkflowMigrationState{}
						}
						if _, err := c.CreateFromMigrationState(ctx, bad); status.Code(err) != codes.Unimplemented {
							return fmt.Errorf("guard %s: %v", change, err)
						}
					}
					if _, row, err := migrationRows(ctx, ns, id); err != nil || row != nil {
						return fmt.Errorf("rejected migration wrote execution: %v %v", row, err)
					}
				}
				if _, err := c.CreateFromMigrationState(ctx, req); err != nil {
					return fmt.Errorf("create on %s: %w", owner, err)
				}
			}
			duplicate := proto.Clone(req).(*schedulerpb.CreateFromMigrationStateRequest)
			duplicate.State.SchedulerState.Schedule.State.Notes = "must not overwrite"
			duplicate.State.SchedulerState.ConflictToken = 99
			if _, err := c.CreateFromMigrationState(ctx, duplicate); status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != fmt.Sprintf("schedule %q is already registered", id) {
				return fmt.Errorf("duplicate on %s: %v", owner, err)
			}
			mark, err := generatorRow(ctx, ns, id, interval)
			if err != nil {
				return err
			}
			deadline := time.Now().Add(35 * time.Second)
			for {
				current, err := generatorRow(ctx, ns, id, interval)
				if err != nil {
					return err
				}
				if current.After(mark) {
					break
				}
				if time.Now().After(deadline) {
					return fmt.Errorf("generator stalled on %s", owner)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Second):
				}
			}
			rid, row, err := migrationRows(ctx, ns, id)
			if err != nil {
				return err
			}
			if phase == 0 {
				runID = rid
			}
			if row == nil || rid == "" || rid != runID || row.Namespace != env.Namespace || row.ConflictToken != 37 || row.GetInfo().GetActionCount() != 0 || row.GetSchedule().GetState().GetNotes() != "keep original" {
				return fmt.Errorf("unexpected migration row on %s: %v", owner, row)
			}
			if err := verifyInvoker(ctx, ns, id, req.State.InvokerState); err != nil {
				return err
			}
			if err := migrationList(ctx, env, id); err != nil {
				return err
			}
			if owner == cluster.Go {
				resp, err := c.DescribeSchedule(ctx, describe)
				if err != nil {
					return err
				}
				d := resp.GetFrontendResponse()
				if len(d.GetConflictToken()) != 8 || binary.LittleEndian.Uint64(d.ConflictToken) != 37 || !d.GetSchedule().GetState().GetPaused() || d.GetInfo().GetActionCount() != 0 || len(d.GetInfo().GetRunningWorkflows()) != 0 || !proto.Equal(d.GetMemo().GetFields()["team"], scheduleUserMemo()) {
					return fmt.Errorf("Go migration reread: %v", d)
				}
			}
			fmt.Printf("paused migration phase %d on %s run %s: duplicate preserved, timer advanced, no workflow starts\n", phase, owner, rid)
			return nil
		})
		if err != nil {
			return err
		}
	}
	if original != cluster.Go {
		return env.Cluster.SwapHistory(ctx, original)
	}
	return nil
}

func migrationList(ctx context.Context, env *Env, id string) error {
	deadline := time.Now().Add(30 * time.Second)
	for {
		resp, err := env.Client.WorkflowService().ListSchedules(ctx, &workflowservice.ListSchedulesRequest{Namespace: env.Namespace, Query: fmt.Sprintf("ScheduleId = '%s' AND TemporalSchedulePaused = true AND ScheduleRunningWorkflowCount = 0 AND ScheduleBufferedStartsCount = 0", id)})
		if err != nil {
			return err
		}
		if len(resp.Schedules) == 1 {
			entry := resp.Schedules[0]
			info := entry.GetInfo()
			if entry.ScheduleId != id || !info.GetPaused() || info.GetNotes() != "keep original" || len(info.GetRecentActions()) != 0 || len(info.GetFutureActionTimes()) != 10 || !proto.Equal(entry.GetMemo().GetFields()["team"], scheduleUserMemo()) {
				return fmt.Errorf("unexpected migrated list: %v", entry)
			}
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("migration visibility missing: %v", resp)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// VerifyWorkerMigration checks persisted state independently of the worker.
// The target ID starts with id, whereas the legacy scheduler workflow does not.
func VerifyWorkerMigration(ctx context.Context, env *Env, ns, id string) (string, error) {
	mark, err := generatorRow(ctx, ns, id, 5*time.Second)
	if err != nil {
		return "", err
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		current, err := generatorRow(ctx, ns, id, 5*time.Second)
		if err != nil {
			return "", err
		}
		if current.After(mark) {
			break
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("no tick after %v", mark)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	run, s, err := migrationRows(ctx, ns, id)
	if err != nil {
		return "", err
	}
	if run == "" || s.GetNamespace() != env.Namespace || s.GetScheduleId() != id || !s.GetSchedule().GetState().GetPaused() || s.GetInfo().GetActionCount() != 0 || s.GetSchedule().GetAction().GetStartWorkflow().GetWorkflowId() != id+"-target" {
		return "", fmt.Errorf("unexpected migrated scheduler %v", s)
	}
	_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
	if err != nil {
		return "", err
	}
	if len(inv.BufferedStarts)+len(inv.CancelWorkflows)+len(inv.TerminateWorkflows) != 0 {
		return "", fmt.Errorf("unexpected pending work: %v", inv)
	}
	return run, migrationList(ctx, env, id)
}
