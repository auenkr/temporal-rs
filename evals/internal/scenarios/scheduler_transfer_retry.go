package scenarios

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func SchedulerTransferRetry(original string) Scenario {
	return schedulerScenario(original, "scheduler_transfer_retry")
}

// Allow for History startup before the first automatic tick. Verify actual
// placement from the persisted rows once the target exists.
func crossShardRetryID(ns string, interval time.Duration) string {
	prefix := "chain-reverse-retry-replay-"
	if os.Getenv("SCHEDULER_FIRST_GRANT") == "1" {
		prefix = "chain-reverse-retry-grant-"
	}
	return crossShardScheduleID(ns, prefix, interval)
}

func crossShardScheduleID(ns, prefix string, interval time.Duration) string {
	first := time.Now().UTC().Truncate(interval)
	for {
		id := prefix + uuid.NewString()
		source := common.WorkflowIDToHistoryShard(ns, id, 4)
		for i := 0; i <= 8; i++ {
			target := id + "-target-" + first.Add(time.Duration(i)*interval).Format(time.RFC3339)
			if common.WorkflowIDToHistoryShard(ns, target, 4) == source {
				break
			}
			if i == 8 {
				return id
			}
		}
	}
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

// The original History has exited with a synced claim. Let Go advance the
// paused schedule without allowing the outstanding transfer to dispatch.
func advanceClaimSource(ctx context.Context, env *Env, ns, id, root string, pending *schedulespb.BufferedStart, targets int) error {
	version := func() (int64, error) {
		row, err := executionRows(ctx, ns, id, root, `SELECT db_record_version FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);`)
		if err != nil {
			return 0, err
		}
		return strconv.ParseInt(row, 10, 64)
	}
	task, err := readPendingSchedulerTask(ctx, ns, id, true)
	if err != nil {
		return err
	}
	env.Cluster.BlockSchedulerDispatch = true
	defer func() { env.Cluster.BlockSchedulerDispatch = false }()
	if err := env.Cluster.RecoverHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		if !env.Cluster.SchedulerDispatchBlocked(pending.RequestId, pending.WorkflowId) {
			return fmt.Errorf("waiting for Go to block transfer %d", task.GetTaskId())
		}
		return nil
	}); err != nil {
		return err
	}
	conn, err := cluster.SchedulerHistory(false)
	if err != nil {
		return err
	}
	defer conn.Close()
	before, err := version()
	if err != nil {
		return err
	}
	const note = "paused during claim recovery"
	_, err = schedulerpb.NewSchedulerServiceClient(conn).PatchSchedule(ctx, &schedulerpb.PatchScheduleRequest{
		NamespaceId: ns, FrontendRequest: &workflowservice.PatchScheduleRequest{
			Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(),
			Patch: &schedulepb.SchedulePatch{Pause: note},
		},
	})
	if err != nil {
		return err
	}
	if err := env.Cluster.CrashService("history"); err != nil {
		return err
	}
	after, err := version()
	if err != nil || after <= before {
		return fmt.Errorf("expected newer source version after %d, got %d: %v", before, after, err)
	}
	_, state, err := schedulerRoot(ctx, ns, id, true)
	if err != nil || !state.GetSchedule().GetState().GetPaused() || state.GetSchedule().GetState().GetNotes() != note {
		return fmt.Errorf("Go pause patch missing: %v", err)
	}
	live, err := readPendingSchedulerTask(ctx, ns, id, true)
	if err != nil || !proto.Equal(task, live) || task.GetRunId() != root {
		return fmt.Errorf("Go patch changed transfer %d: %v", task.GetTaskId(), err)
	}
	fmt.Printf("scheduler claim advanced source=%s transfer=%d versions=%d->%d\n", root, task.GetTaskId(), before, after)
	return schedulerTargetCount(ctx, ns, id, targets)
}

func observeSchedulerOwner(ctx context.Context, ns, id, target string, probe schedulerpb.SchedulerServiceClient) error {
	row, err := executionRows(ctx, ns, id, target, `SELECT encode(sha256(g.decision),'hex'), s.shard_id, s.range_id
		FROM eval_scheduler_grant g, current_chasm_executions c JOIN shards s USING (shard_id)
		WHERE g.phase='resumed' AND g.reserved=:'rid' AND g.target_version>0 AND g.epoch=2
		AND c.namespace_id=uuid_send(:'ns'::uuid) AND c.business_id=:'wid';`)
	fields := strings.Fields(row)
	if err != nil || len(fields) != 3 {
		return fmt.Errorf("missing reconciled scheduler decision: %q %v", row, err)
	}
	digest, err := hex.DecodeString(fields[0])
	if err != nil || len(digest) != sha256.Size {
		return fmt.Errorf("invalid decision digest: %v", err)
	}
	shard, err := strconv.ParseUint(fields[1], 10, 32)
	if err != nil {
		return err
	}
	current, err := strconv.ParseUint(fields[2], 10, 64)
	if err != nil {
		return err
	}
	conn, err := cluster.SchedulerHistory(true)
	if err != nil {
		return err
	}
	defer conn.Close()
	observer := schedulerpb.NewSchedulerServiceClient(conn)
	const header = "eval-scheduler-owner-bin"
	nonce := uuid.New()
	challenge := append(nonce[:], digest...)
	call := func(client schedulerpb.SchedulerServiceClient, data []byte) ([]string, error) {
		var headers metadata.MD
		_, err := client.DescribeSchedule(metadata.AppendToOutgoingContext(ctx, header, string(data)), &schedulerpb.DescribeScheduleRequest{
			NamespaceId: ns, FrontendRequest: &workflowservice.DescribeScheduleRequest{ScheduleId: id},
		}, grpc.Header(&headers))
		return headers.Get(header), err
	}
	if _, err := call(probe, challenge); status.Code(err) != codes.Unauthenticated {
		return fmt.Errorf("expected unapproved peer rejection: %v", err)
	}
	if os.Getenv("SCHEDULER_GO_TARGET") == "1" {
		old, err := cluster.PriorSchedulerObserver()
		if err != nil {
			return err
		}
		defer old.Close()
		if _, err := call(schedulerpb.NewSchedulerServiceClient(old), challenge); status.Code(err) != codes.Unauthenticated {
			return fmt.Errorf("expected prior observer rejection: %v", err)
		}
		fmt.Println("scheduler prior observer rejected after identity rotation")
	}
	stale := append([]byte(nil), challenge...)
	stale[16] ^= 1
	if _, err := call(observer, stale); status.Code(err) != codes.Unauthenticated {
		return fmt.Errorf("expected stale grant rejection: %v", err)
	}
	proofs, err := call(observer, challenge)
	data := append([]byte("scheduler-owner-response-v1"), challenge...)
	data = binary.BigEndian.AppendUint32(data, uint32(shard))
	data = binary.BigEndian.AppendUint64(data, current)
	hash := sha256.Sum256(data)
	expected := append(binary.BigEndian.AppendUint64(nil, current), hash[:]...)
	if err != nil || len(proofs) != 1 || proofs[0] != string(expected) {
		return fmt.Errorf("invalid owner response for shard %d range %d: %v", shard, current, err)
	}
	fmt.Printf("scheduler mTLS observer shard=%d range=%d wrong-role=denied stale=denied\n", shard, current)
	return nil
}

// Lose the response inside the start client, before the Invoker classifies
// the result. Each owner must reload the exact backoff set by its predecessor.
func checkTransferRetry(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, seed *schedulerpb.CreateFromMigrationStateRequest) (*schedulespb.BufferedStart, error) {
	ns, id := seed.NamespaceId, seed.State.SchedulerState.ScheduleId
	grant := strings.HasPrefix(id, "chain-reverse-retry-grant-")
	goTarget := os.Getenv("SCHEDULER_GO_TARGET") == "1"
	crash := grant && original == cluster.Rust && os.Getenv("SCHEDULER_CLAIM_RECOVERY") == "1"
	var reserved string
	postgres := crash && os.Getenv("SCHEDULER_CLAIM_POSTGRES") == "1"
	committed := postgres && os.Getenv("SCHEDULER_CLAIM_COMMITTED") == "1"
	var issuer, recovery int
	if postgres {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_rust_history" ||
			os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
			return nil, fmt.Errorf("scheduler claims require the disposable Actions candidate database")
		}
		_, err := executionRows(ctx, ns, id, "", `CREATE TABLE eval_scheduler_grant (
			slot integer PRIMARY KEY CHECK (slot=1), decision bytea NOT NULL, reserved text NOT NULL,
			phase text NOT NULL CHECK (phase IN ('issued','claimed','rearmed','resumed')),
			issuer bigint NOT NULL, holder bigint, winner integer,
			source_range bigint, source_version bigint, target_version bigint,
			epoch bigint NOT NULL DEFAULT 0, deadline timestamptz);`)
		if err != nil {
			return nil, err
		}
		env.Cluster.SchedulerGrantPostgres = true
		defer func() {
			env.Cluster.SchedulerGrantPostgres = false
			env.Cluster.SchedulerClaimPhase = ""
		}()
	} else if grant && original == cluster.Rust {
		dir, err := os.MkdirTemp("", "scheduler-grant-")
		if err != nil {
			return nil, err
		}
		env.Cluster.SchedulerGrantDir = dir
		defer func() {
			env.Cluster.SchedulerGrantDir = ""
			env.Cluster.SchedulerClaimPhase = ""
			os.RemoveAll(dir)
		}()
	}
	var previous *schedulespb.BufferedStart
	var root, target string
	var transfer int64
	defer func() { env.Cluster.LoseStartResponse = false }()
	for phase, owner := range []string{cluster.Go, original, original, cluster.Go} {
		final := phase == 3
		env.Cluster.LoseStartResponse = !final
		env.Cluster.SchedulerClaimPhase = ""
		if crash && phase == 1 {
			env.Cluster.SchedulerClaimPhase = "hold"
		}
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
				if crash && phase == 1 {
					dir := env.Cluster.SchedulerGrantDir
					issuer = env.Cluster.PIDs()["history"]
					if err := eventually(ctx, 35*time.Second, func() error {
						if postgres {
							row, err := executionRows(ctx, ns, id, "", `SELECT reserved,issuer FROM eval_scheduler_grant WHERE phase='claimed' AND holder=issuer;`)
							var pid int
							if err != nil {
								return err
							}
							if _, err := fmt.Sscan(row, &reserved, &pid); err != nil || pid != issuer {
								return fmt.Errorf("waiting for PostgreSQL claim by %d: %s", issuer, row)
							}
							if committed {
								if err := schedulerTargetCount(ctx, ns, id, 1); err != nil {
									return err
								}
							}
							return uuid.Validate(reserved)
						}
						data, err := os.ReadFile(filepath.Join(dir, "held"))
						if err != nil {
							return err
						}
						reserved = string(data)
						return uuid.Validate(reserved)
					}); err != nil {
						return fmt.Errorf("waiting for synced claim: %w", err)
					}
					pid := env.Cluster.PIDs()["history"]
					if err := env.Cluster.CrashService("history"); err != nil {
						return err
					}
					count := 0
					if committed {
						count = 1
						if err := eventually(ctx, 10*time.Second, func() error {
							row, err := executionRows(ctx, ns, id, reserved, `SELECT count(*) FROM eval_scheduler_grant
								WHERE reserved=:'rid' AND winner>0 AND holder=issuer AND phase='claimed'
								AND epoch=1 AND deadline<=clock_timestamp();`)
							if err != nil || row != "1" {
								return fmt.Errorf("waiting for expired winning lease: %q %v", row, err)
							}
							return nil
						}); err != nil {
							return err
						}
						row, err := executionRows(ctx, ns, previous.WorkflowId, reserved, "SELECT count(*) FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);")
						if err != nil || row != "1" {
							return fmt.Errorf("missing reserved execution %s: %q %v", reserved, row, err)
						}
						_, state, err := schedulerRoot(ctx, ns, id, true)
						if err != nil || state.GetInfo().GetActionCount() != 0 {
							return fmt.Errorf("expected unconfirmed source: %v %v", state, err)
						}
					}
					if err := schedulerTargetCount(ctx, ns, id, count); err != nil {
						return err
					}
					fmt.Printf("scheduler claim crashed pid=%d reserved=%s targets=%d\n", pid, reserved, count)
					if os.Getenv("SCHEDULER_CLAIM_ADVANCE") == "1" {
						if err := advanceClaimSource(ctx, env, ns, id, root, previous, count); err != nil {
							return fmt.Errorf("advance claimed transfer: %w", err)
						}
					}
					env.Cluster.SchedulerClaimPhase = "recover"
					if goTarget {
						if err := env.Cluster.RotateSchedulerIdentity(); err != nil {
							return err
						}
					}
					if err := env.Cluster.RecoverHistory(ctx, original); err != nil {
						return err
					}
					recovery = env.Cluster.PIDs()["history"]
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
					// A recovered transfer may already have waited through
					// multiple owners since the Invoker advanced its watermark.
					base := mark
					if crash && phase == 1 {
						base, err = env.Cluster.RecoveredAttemptTime(b.RequestId, previous.Attempt)
						if err != nil || base.Before(mark) || base.After(time.Now()) {
							return fmt.Errorf("invalid recovery time %v after %v: %v", base, mark, err)
						}
					}
					delay := b.BackoffTime.AsTime().Sub(base)
					if delay < limit*8/10 || delay > limit+2*time.Second {
						return fmt.Errorf("retry delay %s outside jitter window from %v", delay, base)
					}
					if err := checkTransferRetryTimer(ctx, ns, id, b); err != nil {
						return err
					}
				}
				var key persistencepb.ChasmComponentRef
				if err := proto.Unmarshal(ref, &key); err != nil {
					return err
				}
				if grant && phase == 0 && !goTarget {
					if err := schedulerTargetCount(ctx, ns, id, 0); err != nil {
						return err
					}
					_, err := c.PatchSchedule(ctx, &schedulerpb.PatchScheduleRequest{NamespaceId: ns, FrontendRequest: &workflowservice.PatchScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: uuid.NewString(), Patch: &schedulepb.SchedulePatch{Pause: "handover before creation"}}})
					if err == nil {
						root, previous = key.RunId, b
						fmt.Printf("scheduler grant waiting root=%s request=%s targets=0\n", root, b.RequestId)
					}
					return err
				}
				desc, err := env.Client.DescribeWorkflowExecution(ctx, b.WorkflowId, "")
				if err != nil {
					return err
				}
				actual := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
				if phase == 0 {
					root, target = key.RunId, actual
					if goTarget && postgres {
						row, err := executionRows(ctx, ns, id, "", "SELECT count(*) FROM eval_scheduler_grant;")
						if err != nil || row != "0" {
							return fmt.Errorf("unexpected grant before Rust adoption: %q %v", row, err)
						}
						fmt.Printf("scheduler native Go start target=%s request=%s\n", target, b.RequestId)
					}
				}
				if grant && phase == 1 {
					if goTarget && actual != target {
						return fmt.Errorf("Go target replaced: %s != %s", actual, target)
					}
					target = actual
					if crash && actual != reserved {
						return fmt.Errorf("reserved run %s changed to %s", reserved, actual)
					}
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
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "source="+root, "-v", "target="+target)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT shard_id FROM executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND run_id IN (uuid_send(:'source'::uuid),uuid_send(:'target'::uuid)) ORDER BY run_id=uuid_send(:'target'::uuid);`)
	rows, err := cmd.CombinedOutput()
	shards := strings.Fields(string(rows))
	if err != nil || len(shards) != 2 || shards[0] == shards[1] {
		return nil, fmt.Errorf("expected distinct persisted scheduler and target shards: %s %v", rows, err)
	}
	ref, _, _, err := schedulerCallbackRows(ctx, ns, id)
	if err != nil {
		return nil, err
	}
	var saved *callbackpb.CallbackState
	if err := checkTimerRegistration(ctx, env, ref, previous, &saved); err != nil {
		return nil, err
	}
	for index, owner := range []string{original, cluster.Go} {
		err := run(owner, func(client schedulerpb.SchedulerServiceClient) error {
			if err := replayTimerRegistration(ctx, env, id, seed.State.SchedulerState.Schedule.Action.GetStartWorkflow(), previous, saved, owner == cluster.Rust); err != nil {
				return err
			}
			if owner == cluster.Rust && committed && os.Getenv("SCHEDULER_OWNER_TLS") == "1" {
				if err := observeSchedulerOwner(ctx, ns, id, target, client); err != nil {
					return err
				}
			}
			if err := checkTimerRegistration(ctx, env, ref, previous, &saved); err != nil {
				return err
			}
			fmt.Printf("scheduler durable replay owner=%s sourceShard=%s targetShard=%s target=%s\n", owner, shards[0], shards[1], target)
			if index == 1 && os.Getenv("SCHEDULER_CLAIM_COMMITTED") == "1" {
				events, err := strconv.Atoi(os.Getenv("SCHEDULER_RECEIPT_EVENTS"))
				if err != nil || (events != 64 && events != 65) {
					return fmt.Errorf("invalid receipt history length %d", events)
				}
				base := 5
				if strings.HasPrefix(os.Getenv("SCHEDULER_RECEIPT_OUTCOME"), "timeout") {
					base = 3
				}
				for signal := 0; signal < events-base; signal++ {
					if err := env.Client.SignalWorkflow(ctx, previous.WorkflowId, target, "receipt-boundary", signal); err != nil {
						return fmt.Errorf("receipt signal %d: %w", signal, err)
					}
				}
			}
			return singleSchedulerTarget(ctx, ns, id)
		})
		if err != nil {
			return nil, fmt.Errorf("post-commit replay on %s: %w", owner, err)
		}
	}
	if postgres {
		query := `SELECT issuer,holder FROM eval_scheduler_grant WHERE reserved=:'rid' AND phase='resumed' AND issuer<>holder`
		if committed {
			query += ` AND epoch=2 AND winner>0 AND source_range>0 AND source_version>0 AND target_version>0`
		}
		row, err := executionRows(ctx, ns, id, target, query+";")
		if err != nil || row != fmt.Sprintf("%d %d", issuer, recovery) {
			return nil, fmt.Errorf("unexpected durable grant owners %q: %v", row, err)
		}
		fmt.Printf("scheduler PostgreSQL grant issuer=%d recovery=%d target=%s\n", issuer, recovery, target)
	}
	return previous, nil
}
