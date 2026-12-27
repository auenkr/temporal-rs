package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/converter"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func SchedulerToWorkflow(owner string) Scenario {
	return schedulerScenario(owner, "scheduler_to_workflow")
}

func legacyOwner(ctx context.Context, ns, id string) (string, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"), "PGOPTIONS=-c default_transaction_read_only=on")
	cmd.Stdin = strings.NewReader(`SELECT encode(e.run_id,'hex'),p.run_id=e.run_id,p.status FROM executions e LEFT JOIN current_executions p USING(shard_id,namespace_id,workflow_id) WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND e.workflow_id=:'wid';`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("legacy query %w %s", err, out)
	}
	if len(out) == 0 {
		return "", nil
	}
	fields := strings.Split(strings.TrimSpace(string(out)), "|")
	if len(fields) != 3 || fields[1] != "t" || fields[2] != "1" {
		return "", fmt.Errorf("expected one running current legacy workflow: %s", out)
	}
	return fields[0], nil
}

func checkToWorkflow(ctx context.Context, env *Env, owner string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest) error {
	ns, id := seed.NamespaceId, seed.State.SchedulerState.ScheduleId
	seed.State.SchedulerState.ConflictToken = 37
	wid := "temporal-sys-scheduler:" + id
	req := &schedulerpb.MigrateToWorkflowRequest{NamespaceId: ns, ScheduleId: id}
	var old, legacy string
	var closed *schedulerpb.SchedulerState
	for phase := range 2 {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if phase == 0 {
				if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
					return err
				}
				before, root, err := migrationRows(ctx, ns, id)
				if err != nil || before == "" || root.GetClosed() || !root.GetSchedule().GetState().GetPaused() {
					return fmt.Errorf("initial state %v %v", root, err)
				}
				old = before
				if rid, err := legacyOwner(ctx, ns, wid); err != nil || rid != "" {
					return fmt.Errorf("unexpected initial owner %s %v", rid, err)
				}
				start := func() error { _, err := c.MigrateToWorkflow(ctx, req); return err }
				pair := schedulerRace(start, start)
				fmt.Printf("reverse source=%s requests=%v\n", old, pair)
				if pair[0] != nil && pair[1] != nil {
					return fmt.Errorf("both migrations failed %v", pair)
				}
				for _, e := range pair {
					if e != nil && (status.Code(e) != codes.FailedPrecondition || status.Convert(e).Message() != "schedule closed") {
						return e
					}
				}
				if err := eventually(ctx, 30*time.Second, func() error {
					rid, s, err := migrationRows(ctx, ns, id)
					if err != nil || rid != old || !s.GetClosed() || s.GetWorkflowMigration() != nil {
						return fmt.Errorf("waiting for source close %v %v", s, err)
					}
					closed = s
					return nil
				}); err != nil {
					return err
				}
				legacy, err = legacyOwner(ctx, ns, wid)
				if err != nil || legacy == "" {
					return fmt.Errorf("missing owner %s %v", legacy, err)
				}
				event, err := env.Client.GetWorkflowHistory(ctx, wid, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
				if err != nil {
					return err
				}
				var args schedulespb.StartScheduleArgs
				if err := converter.GetDefaultDataConverter().FromPayloads(event.GetWorkflowExecutionStartedEventAttributes().GetInput(), &args); err != nil {
					return err
				}
				if args.GetState().GetScheduleId() != id || args.State.NamespaceId != ns || args.State.ConflictToken != 37 || !args.GetSchedule().GetState().GetPaused() || args.Schedule.State.Notes != "keep original" || args.State.LastProcessedTime == nil || args.GetInfo().GetActionCount() != 0 {
					return fmt.Errorf("wrong restored input %v", &args)
				}
			}
			_, err := c.MigrateToWorkflow(ctx, req)
			fmt.Printf("reverse phase=%d old=%s legacy=%s replay=%v\n", phase, old, legacy, err)
			if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "schedule closed" {
				return fmt.Errorf("unexpected replay %v", err)
			}
			rid, root, err := migrationRows(ctx, ns, id)
			if err != nil || rid != old || !proto.Equal(root, closed) {
				return fmt.Errorf("source changed %v %v", root, err)
			}
			if current, err := legacyOwner(ctx, ns, wid); err != nil || current != legacy {
				return fmt.Errorf("legacy changed %s %v", current, err)
			}
			return schedulerTargetCount(ctx, ns, id, 0)
		})
		if err != nil {
			return err
		}
	}
	return nil
}
