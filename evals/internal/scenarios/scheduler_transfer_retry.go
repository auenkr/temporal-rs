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
	"github.com/google/uuid"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
)

func SchedulerTransferRetry(original string) Scenario {
	return schedulerScenario(original, "scheduler_transfer_retry")
}

func checkTransferRetryTimer(ctx context.Context, ns, id string, start *schedulespb.BufferedStart) error {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(metadata,'hex') FROM chasm_node_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND chasm_path=convert_to('Invoker','UTF8');`)
	data, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("retry timer: %w %s", err, data)
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return err
	}
	var node persistencepb.ChasmNodeMetadata
	if err := proto.Unmarshal(raw, &node); err != nil {
		return err
	}
	attrs := node.GetComponentAttributes()
	timers := attrs.GetPureTasks()
	if start == nil {
		if attrs == nil || len(attrs.GetSideEffectTasks()) != 0 || len(timers) != 0 {
			return fmt.Errorf("expected retired Invoker without tasks: %v", attrs)
		}
		return nil
	}
	if len(attrs.GetSideEffectTasks()) != 0 || len(timers) != 1 || timers[0].TypeId != chasm.GenerateTypeID("scheduler.processBuffer") || !proto.Equal(timers[0].ScheduledTime, start.BackoffTime) {
		return fmt.Errorf("expected one retry timer at %v: %v", start.BackoffTime, attrs)
	}
	return nil
}

// Lose the response inside the start client, before the Invoker classifies
// the result. Each owner must reload the exact backoff set by its predecessor.
func checkTransferRetry(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest) (*schedulespb.BufferedStart, error) {
	ns, id := seed.NamespaceId, seed.State.SchedulerState.ScheduleId
	var previous *schedulespb.BufferedStart
	var root, target string
	var transfer int64
	defer func() { env.Cluster.LoseStartResponse = false }()
	for phase, owner := range []string{cluster.Go, original, original, cluster.Go} {
		final := phase == 3
		env.Cluster.LoseStartResponse = !final
		err := run(owner, func(c schedulerpb.SchedulerServiceClient) error {
			if phase == 0 {
				if _, err := c.CreateFromMigrationState(ctx, seed); err != nil {
					return err
				}
			} else {
				_, inv, _, err := schedulerCallbackRows(ctx, ns, id)
				if err != nil {
					return err
				}
				if len(inv.BufferedStarts) != 1 || !proto.Equal(previous, inv.BufferedStarts[0]) || !time.Now().Before(previous.BackoffTime.AsTime()) {
					return fmt.Errorf("lost pending retry at takeover: %v", inv)
				}
				if err := checkTransferRetryTimer(ctx, ns, id, previous); err != nil {
					return err
				}
			}
			return eventually(ctx, 42*time.Second, func() error {
				ref, inv, _, err := schedulerCallbackRows(ctx, ns, id)
				if err != nil {
					return err
				}
				if len(inv.BufferedStarts) != 1 {
					return fmt.Errorf("expected one tracked start: %v", inv)
				}
				b := inv.BufferedStarts[0]
				mark := inv.LastProcessedTime.AsTime()
				if previous != nil && (mark.Before(previous.BackoffTime.AsTime()) || previous.RequestId != b.RequestId || previous.WorkflowId != b.WorkflowId) {
					return fmt.Errorf("waiting for original request after %v: %v", previous.BackoffTime, inv)
				}
				if final {
					if b.Attempt != 4 || b.RunId != target || !b.HasCallback || b.StartTime == nil || !proto.Equal(b.BackoffTime, previous.BackoffTime) {
						return fmt.Errorf("waiting for recovery of %s: %v", target, b)
					}
				} else {
					if b.Attempt != int64(phase+2) || b.RunId != "" || b.StartTime != nil || b.HasCallback || b.Completed != nil || b.BackoffTime == nil {
						return fmt.Errorf("waiting for retry %d: %v", phase+2, b)
					}
					limit := 27 * time.Second
					if phase == 0 {
						limit = 18 * time.Second
					}
					delay := b.BackoffTime.AsTime().Sub(mark)
					if delay < limit*8/10 || delay > limit+2*time.Second {
						return fmt.Errorf("retry delay %s outside jitter window from watermark %v", delay, mark)
					}
					if err := checkTransferRetryTimer(ctx, ns, id, b); err != nil {
						return err
					}
				}
				var key persistencepb.ChasmComponentRef
				if err := proto.Unmarshal(ref, &key); err != nil {
					return err
				}
				desc, err := env.Client.DescribeWorkflowExecution(ctx, b.WorkflowId, "")
				if err != nil {
					return err
				}
				actual := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
				if phase == 0 {
					root, target = key.RunId, actual
				}
				if actual == "" || actual != target || key.RunId != root {
					return fmt.Errorf("changed run: schedule=%s target=%s", key.RunId, actual)
				}
				losses := 1
				if final {
					losses = 0
				}
				task, err := env.Cluster.RetryTransfer(root, b.RequestId, target, losses)
				if err != nil {
					return err
				}
				if task <= transfer {
					return fmt.Errorf("expected replacement transfer after %d, got %d", transfer, task)
				}
				_, s, err := schedulerRoot(ctx, ns, id, true)
				if err != nil {
					return err
				}
				if s.GetInfo().GetActionCount() != int64(1-losses) || s.GetSchedule().GetState().GetRemainingActions() != 0 {
					return fmt.Errorf("unexpected retry accounting: %v", s)
				}
				if err := singleSchedulerTarget(ctx, ns, id); err != nil {
					return err
				}
				if phase == 0 {
					if _, err := c.PatchSchedule(ctx, &schedulerpb.PatchScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.PatchScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedulepb.SchedulePatch{Pause: "retry handoff"}}}); err != nil {
						return err
					}
				}
				fmt.Printf("scheduler retry owner=%s transfer=%d attempt=%d request=%s target=%s watermark=%v backoff=%v committed=%t\n", owner, task, b.Attempt, b.RequestId, target, mark, b.BackoffTime.AsTime(), final)
				previous, transfer = b, task
				return nil
			})
		})
		if err != nil {
			return nil, fmt.Errorf("retry phase %d owner %s: %w", phase, owner, err)
		}
	}
	return previous, nil
}
