package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func exhaustMapped() bool {
	return loseMappedDelta() && os.Getenv("MAPPED_OUTAGE") == "true" && os.Getenv("MAPPED_EXHAUST") == "true"
}

func mappedRollover() bool {
	return exhaustMapped() && os.Getenv("MAPPED_ROLLOVER") == "true"
}

func repeatedRollover() bool {
	return mappedRollover() && os.Getenv("MAPPED_REPEAT") == "true"
}

func (p *mappedColdProbe) streamEnded(stream int32, err error) {
	n := p.failures.Load()
	if !mappedRollover() || stream != p.verifyStream.Load() || n == 0 {
		return
	}
	fmt.Printf("rollover upstream ended stream=%d failures=%d err=%v\n", stream, n, err)
	delivery := n - p.rollFailures.Load()
	if delivery >= 55 && delivery < 80 && strings.Contains(err.Error(), "max_age") {
		p.agedStream.Store(stream)
	}
}

// Sequence advances survive the failed insert transaction. No task or
// queue rows are injected or removed by the fixture.
func (p *mappedColdProbe) blockDLQ(ctx context.Context) error {
	if !exhaustMapped() || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("EVALS_SCENARIO") != "buffered_owner" || os.Getenv("SQL_HOST") != "127.0.0.1" || p.receiver.name != "standby" {
		return fmt.Errorf("DLQ fault requires isolated mapped standby")
	}
	_, err := (&workerCluster{restoreCluster: p.receiver}).sql(ctx, `
CREATE SEQUENCE mapped_rejections;
CREATE FUNCTION reject_mapped_dlq() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM nextval('mapped_rejections');
  RAISE EXCEPTION 'temporary mapped DLQ outage';
END $$;
CREATE TRIGGER mapped_dlq BEFORE INSERT ON queue_messages FOR EACH ROW
WHEN (NEW.queue_type=2 AND left(NEW.queue_name,17)='3_active_standby_')
EXECUTE FUNCTION reject_mapped_dlq()`)
	return err
}

// These databases belong to one disposable three-cluster case. Reject
// unrelated DLQ messages instead of counting them as this task's disposition.
func (p *mappedColdProbe) deadLetter(ctx context.Context, run *common.WorkflowExecution) (bool, error) {
	row, err := (&workerCluster{restoreCluster: p.receiver}).sql(ctx, `SELECT
		(SELECT count(*) FROM replication_tasks_dlq),
		count(*),coalesce(max(queue_name),''),coalesce(max(encode(message_payload,'hex')),'')
		FROM queue_messages WHERE queue_type=2`)
	if err != nil || row == "0|0||" {
		return false, err
	}
	fields := strings.Split(row, "|")
	if len(fields) != 4 || fields[0] != "0" || fields[1] != "1" || !strings.HasPrefix(fields[2], "3_active_standby_") {
		return false, fmt.Errorf("unexpected DLQ counts or queue")
	}
	raw, err := hex.DecodeString(fields[3])
	var envelope pb.HistoryTask
	var info pb.ReplicationTaskInfo
	if err != nil || proto.Unmarshal(raw, &envelope) != nil || envelope.ShardId != 1 || proto.Unmarshal(envelope.GetBlob().GetData(), &info) != nil ||
		info.TaskId != p.tasks[3].Load() || info.NamespaceId != p.initial.Load().NamespaceId || info.WorkflowId != run.WorkflowId || info.RunId != run.RunId ||
		info.ArchetypeId != standaloneType() || info.GetVersionedTransition().GetTransitionCount() != 3 || !proto.Equal(&info, p.rawVerify.Load()) {
		return false, fmt.Errorf("unmatched DLQ entry shard=%d task=%d transition=%v", envelope.ShardId, info.TaskId, info.VersionedTransition)
	}
	return true, nil
}

func (p *mappedColdProbe) observeExhaustion(ctx context.Context, db *workerCluster, run *common.WorkflowExecution) (bool, error) {
	wait, label := 7*time.Minute, "exhaust released after 80 errors"
	if repeatedRollover() {
		wait, label = 13*time.Minute, "released after two stock rollovers"
	}
	if err := awaitRestoreFor(ctx, wait, label, func(context.Context) error {
		if p.exhausted.Load() == nil {
			return fmt.Errorf("repair failures=%d unsafe=%t", p.failures.Load(), p.unsafe.Load())
		}
		return nil
	}); err != nil {
		return false, err
	}
	task := p.tasks[3].Load()
	blocked := os.Getenv("MAPPED_DLQ_FAULT") == "true"
	target := &workerCluster{restoreCluster: p.receiver}
	for {
		dead, err := p.deadLetter(ctx, run)
		if err != nil {
			return false, err
		}
		s, err := cleanupRead(ctx, db, 0, task)
		before := p.failedRepair.Load()
		if err != nil || p.unsafe.Load() || s.task != before.task || s.epoch != before.epoch || s.slow < p.lastCursor.Load() || s.slow > task || (s.slow != before.slow && !p.pendingWatermark.Load()) {
			return false, fmt.Errorf("unsafe exhaustion cursor=%d held=%d err=%v", s.slow, p.held[3].Load(), err)
		}
		elapsed := time.Since(*p.exhausted.Load())
		if blocked {
			if dead || p.held[3].Load() != 0 || p.replayed.Load() {
				return false, fmt.Errorf("task advanced during DLQ write failure")
			}
			value, err := target.sql(ctx, "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM mapped_rejections")
			if err != nil {
				return false, err
			}
			failures, err := strconv.Atoi(value)
			if err != nil {
				return false, err
			}
			if failures >= 2 {
				fmt.Printf("DLQ failures retained task=%d failures=%d cursor=%d held=0\n", task, failures, s.slow)
				if _, err := target.sql(ctx, "DROP TRIGGER mapped_dlq ON queue_messages"); err != nil {
					return false, err
				}
				blocked = false
			}
		}
		fmt.Printf("exhaust released=%s cursor=%d held=%d dlq=%t repaired=%t\n", elapsed, s.slow, p.held[3].Load(), dead, p.replayed.Load())
		if p.replayed.Load() {
			if dead {
				return false, fmt.Errorf("repair and DLQ both observed")
			}
			return false, nil
		}
		if err := p.checkPriorHeartbeat(ctx, uuid.MustParse(run.RunId)); err != nil && !p.replayed.Load() {
			return false, err
		}
		// Release promptly once the exact task is durable in DLQ. A prolonged
		// ACK hold can itself cause a new stream and duplicate delivery.
		if dead && p.held[3].Load() > task {
			fmt.Printf("exhaust durable DLQ matches Verify before release task=%d held=%d cursor=%d\n", task, p.held[3].Load(), s.slow)
			p.released.Store(3)
			return true, awaitRestoreFor(ctx, 150*time.Second, "exhaust DLQ retained after source cleanup", func(ctx context.Context) error {
				after, err := cleanupRead(ctx, db, 0, task)
				if err != nil || after.slow <= task || after.task != "absent" {
					return fmt.Errorf("waiting for source cleanup cursor=%d err=%v", after.slow, err)
				}
				ok, err := p.deadLetter(ctx, run)
				if err != nil || !ok || p.replayed.Load() || p.unsafe.Load() {
					return fmt.Errorf("unexpected final DLQ disposition: %v", err)
				}
				if time.Since(*p.exhausted.Load()) < 30*time.Second {
					return fmt.Errorf("observing post-release standby state")
				}
				return p.checkPriorHeartbeat(ctx, uuid.MustParse(run.RunId))
			})
		}
		if elapsed >= 30*time.Second {
			return false, fmt.Errorf("no recovery or durable DLQ with covering ACK after release")
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
