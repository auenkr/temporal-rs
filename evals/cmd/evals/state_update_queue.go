package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync/atomic"
	"syscall"
	"time"

	admin "go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
)

func killUpdateReceiver(cmd *exec.Cmd) error {
	if err := cmd.Process.Kill(); err != nil {
		return err
	}
	if err := cmd.Wait(); err == nil || cmd.ProcessState == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		return fmt.Errorf("expected receiver SIGKILL: %v", err)
	}
	return nil
}

type updateQueueProbe struct {
	ready      chan struct{}
	id         int64
	streams    atomic.Int32
	deliveries atomic.Int32
	acked      atomic.Int32
}

// Advance past the ordinary HIGH history exactly once, leaving the generated
// LOW snapshot unacknowledged. Only the real standby consumes it from here.
func seedUpdateQueue(ctx context.Context, active *restoreCluster, source hs.HistoryServiceClient, name string, last snapshotRun) (int64, error) {
	call, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	stream, err := source.StreamWorkflowReplicationMessages(tieredShardContext(call, 1, 1))
	if err != nil {
		return 0, err
	}
	// With no persisted reader, Go starts both lanes at the current queue end.
	var id, high, low int64
	generated := false
	for id == 0 || high <= id {
		frame, err := stream.Recv()
		if err != nil {
			return 0, fmt.Errorf("capture terminal queue position high=%d low=%d task=%d: %w", high, low, id, err)
		}
		batch := frame.GetMessages()
		switch batch.GetPriority() {
		case enums.TASK_PRIORITY_HIGH:
			high = batch.ExclusiveHighWatermark
		case enums.TASK_PRIORITY_LOW:
			low = batch.ExclusiveHighWatermark
			for _, task := range batch.ReplicationTasks {
				snapshot := task.GetSyncWorkflowStateTaskAttributes()
				if id != 0 || !snapshot.GetIsForceReplication() || snapshot.GetWorkflowState().GetExecutionState().GetRunId() != last.run.RunId || task.SourceTaskId >= batch.ExclusiveHighWatermark {
					return 0, fmt.Errorf("unexpected LOW task %d", task.SourceTaskId)
				}
				id = task.SourceTaskId
			}
		default:
			return 0, fmt.Errorf("expected tiered stream")
		}
		if !generated && high > 0 && low > 0 {
			resp, err := admin.NewAdminServiceClient(active.conn).GenerateLastHistoryReplicationTasks(call, &admin.GenerateLastHistoryReplicationTasksRequest{
				Namespace: name, Execution: last.run, TargetClusters: []string{"standby"},
			})
			if err != nil || resp.GetHistoryLength() != int64(len(last.events.Events)) {
				return 0, fmt.Errorf("generate terminal snapshot: %v %v", resp, err)
			}
			generated = true
		}
	}
	positions := [3]int64{id, high, id}
	if err := stream.Send(tieredAck(positions, enums.REPLICATION_FLOW_CONTROL_COMMAND_RESUME)); err != nil {
		return 0, err
	}
	return id, checkTieredAck(call, positions)
}

func queuedUpdateRecovery(ctx context.Context, active, standby *restoreCluster, source hs.HistoryServiceClient, name, ns string, relay *gapRelay, chain []snapshotRun, rust bool, verify func() error) error {
	probe := relay.updateQueue
	id, err := seedUpdateQueue(ctx, active, source, name, chain[2])
	if err != nil {
		return err
	}
	probe.id = id
	crash := os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-three-runs-queue-crash"
	restartPending := crash || os.Getenv("SNAPSHOT_TOKEN_CASE") == "update-three-runs-queue-outage"
	query := snapshotQuery(ctx, ns, chain[2].run)
	if restartPending {
		// Count committed publications, including any that might later be replaced.
		if output, err := query(`
CREATE TABLE queued_update_publications (relation_name text, run_id bytea);
CREATE FUNCTION record_update_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO queued_update_publications VALUES (TG_TABLE_NAME, NEW.run_id);
  RETURN NEW;
END;
$$;
CREATE TRIGGER queued_execution AFTER INSERT ON executions FOR EACH ROW
  WHEN (NEW.workflow_id = :'wf') EXECUTE FUNCTION record_update_publication();
CREATE TRIGGER queued_owner AFTER INSERT ON current_executions FOR EACH ROW
  WHEN (NEW.workflow_id = :'wf') EXECUTE FUNCTION record_update_publication();`); err != nil {
			return fmt.Errorf("install publication counters: %s: %w", output, err)
		}
	}
	checkPublications := func(want string) error {
		counts, err := query(`SELECT count(*), count(*) FILTER (WHERE relation_name='executions'),
count(*) FILTER (WHERE relation_name='current_executions'),
count(*) FILTER (WHERE run_id=decode(replace(:'run','-',''),'hex')),
count(DISTINCT xmin::text) FROM queued_update_publications;`)
		if err != nil || counts != want {
			return fmt.Errorf("publication counts %q want %q: %v", counts, want, err)
		}
		return nil
	}
	binary := os.Getenv("GO_SERVER")
	if rust {
		binary = os.Getenv("RUST_SERVER")
	}
	outage := &middleOutage{runID: chain[1].run.RunId}
	if crash && rust {
		outage.interrupted = make(chan struct{})
	}
	relay.middleOutage.Store(outage)
	defer relay.middleOutage.Store(nil)
	close(probe.ready)
	position := func(call context.Context) (int64, error) {
		_, scopes, err := mappedReaderScopes(call, 1, 1)
		if err != nil {
			return 0, err
		}
		ids, err := tieredPositions(scopes)
		return ids[0], err
	}
	checkPending := func() error {
		if pos, err := position(ctx); err != nil || pos != id || probe.acked.Load() != 0 {
			return fmt.Errorf("premature progress task=%d checkpoint=%d: %v", id, pos, err)
		}
		for _, item := range chain {
			if rows, err := snapshotStorage(ctx, ns, item.run); err != nil || rows != "" {
				return fmt.Errorf("partial queued publication %q: %v", rows, err)
			}
		}
		if restartPending {
			return checkPublications("0|0|0|0|0")
		}
		return nil
	}
	restart := func(label string, pending bool) (int32, error) {
		cmd := standby.peers[0]
		if crash {
			if pending {
				select {
				case <-outage.interrupted:
					return 0, fmt.Errorf("middle read ended before receiver crash")
				default:
				}
			}
			if err := killUpdateReceiver(cmd); err != nil {
				return 0, err
			}
			if pending {
				select {
				case <-outage.interrupted:
				case <-time.After(10 * time.Second):
					return 0, fmt.Errorf("middle read remained open after receiver crash")
				}
				if err := checkPending(); err != nil {
					return 0, err
				}
			}
			fmt.Printf("receiver SIGKILL pid=%d pending=%t task=%d\n", cmd.Process.Pid, pending, id)
		} else if err := stopRestoreServer(cmd); err != nil {
			return 0, err
		}
		streams := probe.streams.Load()
		peer, err := standby.launch(ctx, binary, label, "history")
		if err != nil {
			return 0, err
		}
		standby.peers[0] = peer
		return streams, nil
	}
	var pendingStreams int32
	if rust {
		if err := awaitRestore(ctx, "automatic retry observed while middle unavailable", func(call context.Context) error {
			if probe.deliveries.Load() < 2 || outage.hits.Load() < 2 {
				return fmt.Errorf("streams=%d deliveries=%d outages=%d", probe.streams.Load(), probe.deliveries.Load(), outage.hits.Load())
			}
			return nil
		}); err != nil {
			return err
		}
		if err := checkPending(); err != nil {
			return err
		}
		if restartPending {
			pendingStreams, err = restart("update-queue-pending", true)
			if err != nil {
				return err
			}
			deliveries, failures := probe.deliveries.Load(), outage.hits.Load()
			if err := awaitRestore(ctx, "replacement retried pending LOW task during outage", func(call context.Context) error {
				if probe.streams.Load() <= pendingStreams || probe.deliveries.Load() <= deliveries || outage.hits.Load() <= failures {
					return fmt.Errorf("waiting for replacement retry of task %d", id)
				}
				return nil
			}); err != nil {
				return err
			}
			if err := checkPending(); err != nil {
				return err
			}
			fmt.Printf("held LOW task=%d restart after stream=%d replacement=%d outages=%d publications=0\n", id, pendingStreams, probe.streams.Load(), outage.hits.Load())
		}
		relay.middleOutage.Store(nil)
	}
	waitAck := func(after int32) error {
		return awaitRestore(ctx, "terminal queue checkpoint durable", func(call context.Context) error {
			pos, err := position(call)
			if err != nil || pos <= id || probe.acked.Load() <= after {
				return fmt.Errorf("task=%d checkpoint=%d streams=%d acked=%d deliveries=%d: %v", id, pos, probe.streams.Load(), probe.acked.Load(), probe.deliveries.Load(), err)
			}
			return nil
		})
	}
	if err := waitAck(pendingStreams); err != nil {
		return err
	}
	if err := verify(); err != nil {
		return err
	}
	if !rust && (outage.hits.Load() != 0 || probe.deliveries.Load() != 1) {
		return fmt.Errorf("unexpected Go proof reads or deliveries: %d %d", outage.hits.Load(), probe.deliveries.Load())
	}
	rows, err := snapshotStorage(ctx, ns, chain[2].run)
	if err != nil || rows == "" {
		return fmt.Errorf("missing terminal storage: %v", err)
	}
	if restartPending {
		if err := checkPublications("2|1|1|2|1"); err != nil {
			return err
		}
	}
	deliveries, reads := probe.deliveries.Load(), relay.stateReads.Load()
	streams, err := restart("update-queue-restart", false)
	if err != nil {
		return err
	}
	if err := waitAck(streams); err != nil {
		return err
	}
	if err := verify(); err != nil {
		return err
	}
	after, err := snapshotStorage(ctx, ns, chain[2].run)
	if err != nil || after != rows || probe.deliveries.Load() != deliveries || relay.stateReads.Load() != reads {
		return fmt.Errorf("restart changed storage or repeated terminal work: %v", err)
	}
	if restartPending {
		if err := checkPublications("2|1|1|2|1"); err != nil {
			return err
		}
		fmt.Println("verified single terminal execution and owner publication across restart")
	}
	fmt.Printf("verified queued update task=%d rust=%v outages=%d deliveries=%d streams=%d restart=%d\n", id, rust, outage.hits.Load(), deliveries, streams, probe.acked.Load())
	return nil
}
