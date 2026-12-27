package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"go.temporal.io/api/workflowservice/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func SchedulerPublicIDReuse(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_public_id_reuse")
}

func SchedulerIDReuse(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_id_reuse")
}

// Read all retained executions and the current pointer in a single statement.
// The unique prefix also catches any unintended target execution.
func verifyReuse(ctx context.Context, ns, id, old string, closed *schedulerpb.SchedulerState, notes string, deleted bool) error {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", "|", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"), "PGOPTIONS=-c default_transaction_read_only=on")
	cmd.Stdin = strings.NewReader(`SELECT e.workflow_id,encode(e.run_id,'hex'),encode(p.run_id,'hex'),encode(c.data,'hex')
FROM executions e LEFT JOIN current_chasm_executions p ON p.shard_id=e.shard_id AND p.namespace_id=e.namespace_id AND p.business_id=e.workflow_id
LEFT JOIN chasm_node_maps c ON e.shard_id=c.shard_id AND e.namespace_id=c.namespace_id AND e.workflow_id=c.workflow_id AND e.run_id=c.run_id AND octet_length(c.chasm_path)=0
WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND starts_with(e.workflow_id,:'wid');`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("reuse snapshot: %w %s", err, out)
	}
	rows := strings.Split(strings.TrimSpace(string(out)), "\n")
	var replacement, pointer string
	seen := false
	for _, row := range rows {
		f := strings.Split(row, "|")
		if len(f) != 4 || f[0] != id || f[1] == "" || f[2] == "" || (pointer != "" && pointer != f[2]) {
			return fmt.Errorf("unexpected execution or pointer %.180s", row)
		}
		pointer = f[2]
		data, err := hex.DecodeString(f[3])
		s := new(schedulerpb.SchedulerState)
		if err != nil || len(data) == 0 || proto.Unmarshal(data, s) != nil {
			return fmt.Errorf("bad root %s", f[1])
		}
		fmt.Printf("reuse run=%s current=%s closed=%t notes=%q actions=%d\n", f[1], pointer, s.Closed, s.GetSchedule().GetState().GetNotes(), s.GetInfo().GetActionCount())
		if f[1] == old {
			seen = proto.Equal(closed, s)
			continue
		}
		replacement = f[1]
		if s.Closed != deleted || s.Sentinel || !s.GetSchedule().GetState().GetPaused() || s.GetSchedule().GetState().GetNotes() != notes || s.GetInfo().GetActionCount() != 0 {
			return fmt.Errorf("unexpected replacement %v", s)
		}
	}
	if len(rows) != 2 || !seen || replacement == "" || pointer != replacement {
		return fmt.Errorf("rows=%d original unchanged=%t replacement=%s current=%s", len(rows), seen, replacement, pointer)
	}
	if dir := os.Getenv("HISTORY_PEERS"); dir != "" && os.Getenv("EVALS_SCENARIO") == "scheduler_public_id_reuse" {
		return os.WriteFile(filepath.Join(dir, fmt.Sprintf("%s-%t.tsv", id, deleted)), []byte(strings.ReplaceAll(string(out), "|", "\t")), 0600)
	}
	return nil
}

func checkIDReuse(ctx context.Context, c schedulerpb.SchedulerServiceClient, build func(string) *schedulerpb.CreateFromMigrationStateRequest, public bool) error {
	var frontend workflowservice.WorkflowServiceClient
	if public {
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		frontend = workflowservice.NewWorkflowServiceClient(conn)
	}
	for _, order := range []string{"before", "after", "race"} {
		id := uuid.NewString()
		seed := build(id)
		ns := seed.NamespaceId
		if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
			return err
		}
		req := &schedulerpb.DeleteScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.DeleteScheduleRequest{Namespace: seed.State.SchedulerState.Namespace, ScheduleId: id, Identity: "stale-delete"}}

		remove := func() error {
			if public {
				_, err := frontend.DeleteSchedule(ctx, req.FrontendRequest)
				return err
			}
			_, err := c.DeleteSchedule(ctx, req)
			return err
		}
		if err := remove(); err != nil {
			return err
		}
		old, closed, err := migrationRows(ctx, ns, id)
		if err != nil || old == "" || !closed.GetClosed() || closed.GetInfo().GetActionCount() != 0 {
			return fmt.Errorf("bad initial closure %v %v", closed, err)
		}
		create := func(notes string) error {
			r := build(id)
			r.State.SchedulerState.Schedule.State.Notes = notes
			_, err := c.CreateFromMigrationState(ctx, r)
			return err
		}
		first := func() error { return create("replacement A") }
		notes := "replacement A"
		var replay, reuse error
		switch order {
		case "before":
			replay = remove()
			reuse = first()
		case "after":
			pair := schedulerRace(first, func() error { return create("replacement B") })
			winner := 0
			if pair[0] != nil {
				winner, notes = 1, "replacement B"
			}
			loser := pair[1-winner]
			fmt.Printf("reuse contenders=%v\n", pair)
			if pair[winner] != nil || status.Code(loser) != codes.AlreadyExists || status.Convert(loser).Message() != fmt.Sprintf("schedule %q is already registered", id) {
				return fmt.Errorf("unexpected contenders %v", pair)
			}
			if err := verifyReuse(ctx, ns, id, old, closed, notes, false); err != nil {
				return err
			}
			replay = remove()
		case "race":
			pair := schedulerRace(remove, first)
			replay, reuse = pair[0], pair[1]
		}
		fmt.Printf("reuse order=%s old=%s import=%v stale=%v\n", order, old, reuse, replay)
		rejected := status.Code(replay) == codes.FailedPrecondition && status.Convert(replay).Message() == "schedule closed"
		if public {
			rejected = status.Code(replay) == codes.NotFound && status.Convert(replay).Message() == "workflow not found for ID: temporal-sys-scheduler:"+id
		}
		if reuse != nil || (order == "before" && replay == nil) || (order == "after" && replay != nil) || (replay != nil && !rejected) {
			return fmt.Errorf("unexpected %s outcome import=%v stale=%v", order, reuse, replay)
		}
		if err := verifyReuse(ctx, ns, id, old, closed, notes, replay == nil); err != nil {
			return fmt.Errorf("%s: %w", order, err)
		}
		if public {
			data, err := json.Marshal(map[string]string{"id": id, "old": old, "replay": status.Code(replay).String(), "winner": notes})
			if err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(os.Getenv("HISTORY_PEERS"), order+".json"), data, 0600); err != nil {
				return err
			}
		}
	}
	return nil
}
