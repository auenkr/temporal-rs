package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"go.temporal.io/server/api/historyservice/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func SchedulerOwnership(original string) Scenario {
	return schedulerScenario(original, "scheduler_ownership")
}

// Force a new shard range while History still holds a successful start reply.
func rotateSchedulerShard(ctx context.Context, env *Env, c schedulerpb.SchedulerServiceClient, describe *schedulerpb.DescribeScheduleRequest, ns, id string, pending *schedulespb.BufferedStart, rid, owner string) error {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", " ", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT c.shard_id,s.range_id FROM chasm_node_maps c JOIN shards s USING(shard_id) WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.workflow_id=:'wid' AND c.chasm_path=convert_to('Invoker','UTF8');`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("scheduler shard: %w %s", err, out)
	}
	var shard int32
	var epoch int64
	if _, err := fmt.Sscan(string(out), &shard, &epoch); err != nil {
		return err
	}
	if owner == cluster.Rust && !env.Cluster.SchedulerHeldRange(pending.RequestId, epoch) {
		return fmt.Errorf("initial reply missing for range %d", epoch)
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	h := historyservice.NewHistoryServiceClient(conn)
	bounded, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if _, err := h.CloseShard(bounded, &historyservice.CloseShardRequest{ShardId: shard}); err != nil {
		return err
	}
	return eventually(bounded, 25*time.Second, func() error {
		// Route a real read to the shard to trigger reacquisition.
		_, _ = c.DescribeSchedule(bounded, describe)
		reply, err := h.GetShard(bounded, &historyservice.GetShardRequest{ShardId: shard})
		if err != nil {
			return err
		}
		next := reply.GetShardInfo().GetRangeId()
		if next <= epoch || owner == cluster.Rust && !env.Cluster.SchedulerHeldRange(pending.RequestId, next) {
			return fmt.Errorf("waiting for replacement shard %d range %d -> %d", shard, epoch, next)
		}
		_, inv, _, err := schedulerCallbackRows(bounded, ns, id)
		if err != nil {
			return err
		}
		if len(inv.BufferedStarts) != 1 || !proto.Equal(inv.BufferedStarts[0], pending) {
			return fmt.Errorf("stale acknowledgment %v", inv)
		}
		if err := singleSchedulerTarget(bounded, ns, id); err != nil {
			return err
		}
		fmt.Printf("scheduler ownership owner=%s shard=%d range=%d next=%d request=%s run=%s pending=true executions=1\n", owner, shard, epoch, next, pending.RequestId, rid)
		return nil
	})
}

func SchedulerConcurrent(original string) Scenario {
	return schedulerScenario(original, "scheduler_concurrent")
}

func replaceSchedulerOwner(ctx context.Context, env *Env, ns, id string, pending *schedulespb.BufferedStart, rid, owner, recovery string, deferred ...*schedulespb.BufferedStart) error {
	epoch := func() (int64, error) {
		cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT s.range_id FROM chasm_node_maps c JOIN shards s USING(shard_id) WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.workflow_id=:'wid' AND c.chasm_path=convert_to('Invoker','UTF8');`)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return 0, fmt.Errorf("scheduler range: %w %s", err, out)
		}
		var value int64
		_, err = fmt.Sscan(string(out), &value)
		return value, err
	}
	first, err := epoch()
	if err != nil {
		return err
	}
	var replacement int64
	return env.Cluster.ReplaceHeldHistory(ctx, recovery, pending.RequestId, pending.WorkflowId, rid, func() error {
		current, err := epoch()
		if err != nil {
			return err
		}
		if current <= first || replacement != 0 && current != replacement {
			return fmt.Errorf("unexpected range %d -> %d -> %d", first, replacement, current)
		}
		if recovery == cluster.Rust && !env.Cluster.SchedulerHeldRange(pending.RequestId, current) {
			return fmt.Errorf("missing held range %d", current)
		}
		_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
		if err != nil {
			return err
		}
		if len(inv.BufferedStarts) != 1+len(deferred) || len(deferred) == 1 && !proto.Equal(deferred[0], inv.BufferedStarts[1]) || !samePendingAction(pending, inv.BufferedStarts[0], recovery) {
			return fmt.Errorf("unexpected stale mutation %v", inv)
		}
		if err := singleSchedulerTarget(ctx, ns, id); err != nil {
			return err
		}
		fmt.Printf("scheduler concurrent from=%s to=%s range=%d next=%d resumed=%t pending=true executions=1 run=%s\n", owner, recovery, first, current, replacement != 0, rid)
		replacement = current
		return nil
	})
}
