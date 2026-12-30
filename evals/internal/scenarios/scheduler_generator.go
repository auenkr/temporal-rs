package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	enumspb "go.temporal.io/api/enums/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Read the persisted generator, independent of the owner's in-memory cache.
func generatorRow(ctx context.Context, ns, id string, interval time.Duration) (time.Time, error) {
	return checkGeneratorRow(ctx, ns, id, interval, 0, 10, nil)
}

func readGenerator(ctx context.Context, ns, id string) (*schedulerpb.GeneratorState, *persistencepb.ChasmNodeMetadata, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", " ", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex'),encode(metadata,'hex') FROM chasm_node_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND chasm_path=convert_to('Generator','UTF8');`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, nil, fmt.Errorf("read generator: %w %s", err, out)
	}
	fields := strings.Fields(string(out))
	if len(fields) != 2 {
		return nil, nil, fmt.Errorf("unexpected generator row %q", out)
	}
	g := &schedulerpb.GeneratorState{}
	meta := &persistencepb.ChasmNodeMetadata{}
	for i, m := range []proto.Message{g, meta} {
		b, err := hex.DecodeString(fields[i])
		if err != nil {
			return nil, nil, err
		}
		if err := proto.Unmarshal(b, m); err != nil {
			return nil, nil, err
		}
	}
	return g, meta, nil
}

func checkGeneratorRow(ctx context.Context, ns, id string, interval, phase time.Duration, count int, updated *timestamppb.Timestamp) (time.Time, error) {
	g, meta, err := readGenerator(ctx, ns, id)
	if err != nil {
		return time.Time{}, err
	}
	mark := g.GetLastProcessedTime().AsTime()
	taskMark := g.GetLastProcessedTaskTime().AsTime()
	if updated != nil {
		if !proto.Equal(g.LastProcessedTime, updated) || taskMark.Before(mark) {
			return time.Time{}, fmt.Errorf("unexpected resumed generator %v after update %v", g, updated)
		}
	} else if !mark.Equal(taskMark) {
		return time.Time{}, fmt.Errorf("unexpected paused generator %v", g)
	}
	if len(g.FutureActionTimes) != count {
		return time.Time{}, fmt.Errorf("want %d future actions, got %v", count, g)
	}
	next := mark.Add(-phase).Truncate(interval).Add(interval + phase)
	for i, fire := range g.FutureActionTimes {
		if !fire.AsTime().Equal(next.Add(time.Duration(i) * interval)) {
			return time.Time{}, fmt.Errorf("future actions %v after %v", g.FutureActionTimes, mark)
		}
	}
	tasks := meta.GetComponentAttributes().GetPureTasks()
	if updated != nil {
		for _, task := range tasks {
			if task.GetScheduledTime().AsTime().Equal(next) {
				return mark, nil
			}
		}
		return time.Time{}, fmt.Errorf("missing resumed wake at %v, got %v", next, tasks)
	}
	if len(tasks) != 1 || !tasks[0].GetScheduledTime().AsTime().Equal(next) {
		return time.Time{}, fmt.Errorf("expected one wake at %v, got %v", next, tasks)
	}
	return mark, nil
}

func checkGenerator(ctx context.Context, env *Env, ns, id, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, describe *schedulerpb.DescribeScheduleRequest, interval time.Duration, retained *schedulerpb.InvokerState) error {
	for _, owner := range []string{original, original, cluster.Go} {
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			mark, err := generatorRow(ctx, ns, id, interval)
			if err != nil {
				return err
			}
			deadline := time.Now().Add(40 * time.Second)
			for time.Now().Before(deadline) {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Second):
				}
				current, err := generatorRow(ctx, ns, id, interval)
				if err != nil {
					return err
				}
				if current.After(mark) {
					fmt.Printf("paused generator advanced on %s from %v to %v\n", owner, mark, current)
					if retained != nil {
						if err := verifyInvoker(ctx, ns, id, retained); err != nil {
							return err
						}
					}
					if owner == cluster.Go {
						resp, err := c.DescribeSchedule(ctx, describe)
						if err != nil {
							return err
						}
						info := resp.GetFrontendResponse().GetInfo()
						if retained != nil {
							if info.GetActionCount() != 1 || info.GetBufferSize() != 0 || len(info.GetRunningWorkflows()) != 0 || len(info.GetRecentActions()) != 1 || info.GetRecentActions()[0].GetStartWorkflowResult().GetRunId() != retained.BufferedStarts[0].RunId || info.GetRecentActions()[0].GetStartWorkflowStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
								return fmt.Errorf("retained invoker history: %v", info)
							}
						} else if info.GetActionCount() != 0 {
							return fmt.Errorf("unexpected starts: %v", info)
						}
						if !resp.GetFrontendResponse().GetSchedule().GetState().GetPaused() {
							return fmt.Errorf("unexpected paused schedule %v", resp)
						}
					}
					return nil
				}
			}
			return fmt.Errorf("generator stuck on %s at %v", owner, mark)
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

func seedInvoker(req *schedulerpb.CreateFromMigrationStateRequest) *schedulerpb.InvokerState {
	s := req.State.SchedulerState
	s.Info.ActionCount = 1
	at := timestamppb.New(time.Now().Add(-time.Minute))
	i := req.State.InvokerState
	i.BufferedStarts = []*schedulespb.BufferedStart{{Attempt: 1, RequestId: "retained-" + s.ScheduleId, WorkflowId: s.ScheduleId + "-target", RunId: s.ScheduleId, ActualTime: at, StartTime: at, Completed: &schedulespb.CompletedResult{Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, CloseTime: at}}}
	return proto.Clone(i).(*schedulerpb.InvokerState)
}

func verifyInvoker(ctx context.Context, ns, id string, want *schedulerpb.InvokerState) error {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex') FROM chasm_node_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND chasm_path=convert_to('Invoker','UTF8');`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("read invoker: %w %s", err, out)
	}
	data, err := hex.DecodeString(strings.TrimSpace(string(out)))
	if err != nil {
		return err
	}
	got := &schedulerpb.InvokerState{}
	if err := proto.Unmarshal(data, got); err != nil {
		return err
	}
	if !proto.Equal(got, want) {
		return fmt.Errorf("invoker changed across ownership: got %v want %v", got, want)
	}
	if len(got.BufferedStarts) == 0 {
		return nil
	}
	fmt.Printf("retained invoker request %s with original run and completion\n", got.BufferedStarts[0].RequestId)
	return nil
}
