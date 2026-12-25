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
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
)

// Read the persisted generator, independent of the owner's in-memory cache.
func generatorRow(ctx context.Context, ns, id string, interval time.Duration) (time.Time, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", " ", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex'),encode(metadata,'hex') FROM chasm_node_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND chasm_path=convert_to('Generator','UTF8');`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return time.Time{}, fmt.Errorf("read generator: %w %s", err, out)
	}
	fields := strings.Fields(string(out))
	if len(fields) != 2 {
		return time.Time{}, fmt.Errorf("unexpected generator row %q", out)
	}
	g := &schedulerpb.GeneratorState{}
	meta := &persistencepb.ChasmNodeMetadata{}
	for i, m := range []proto.Message{g, meta} {
		b, err := hex.DecodeString(fields[i])
		if err != nil {
			return time.Time{}, err
		}
		if err := proto.Unmarshal(b, m); err != nil {
			return time.Time{}, err
		}
	}
	mark := g.GetLastProcessedTime().AsTime()
	if !mark.Equal(g.GetLastProcessedTaskTime().AsTime()) || len(g.FutureActionTimes) != 10 {
		return time.Time{}, fmt.Errorf("unexpected paused generator %v", g)
	}
	next := mark.Truncate(interval).Add(interval)
	for i, fire := range g.FutureActionTimes {
		if !fire.AsTime().Equal(next.Add(time.Duration(i) * interval)) {
			return time.Time{}, fmt.Errorf("future actions %v after %v", g.FutureActionTimes, mark)
		}
	}
	tasks := meta.GetComponentAttributes().GetPureTasks()
	if len(tasks) != 1 || !tasks[0].GetScheduledTime().AsTime().Equal(next) {
		return time.Time{}, fmt.Errorf("expected one wake at %v, got %v", next, tasks)
	}
	return mark, nil
}

func checkGenerator(ctx context.Context, env *Env, ns, id, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, describe *schedulerpb.DescribeScheduleRequest, interval time.Duration) error {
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
					if owner == cluster.Go {
						resp, err := c.DescribeSchedule(ctx, describe)
						if err != nil {
							return err
						}
						if !resp.GetFrontendResponse().GetSchedule().GetState().GetPaused() || resp.GetFrontendResponse().GetInfo().GetActionCount() != 0 {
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
