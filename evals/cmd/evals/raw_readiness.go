package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"sync/atomic"

	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Stream numbers restart at one in a fresh relay process. Pointer identity
// distinguishes those generations as well as reconnects within one process.
type reverseStream struct {
	id  int32
	ack atomic.Int64
}

type reverseSample struct {
	fresh          bool
	ack, persisted int64
}

func (s reverseSample) ready(target int64) bool {
	return target > 0 && s.fresh && s.ack > target && s.persisted > target
}

// Read only the standby's durable shard-1 reader for active shard 1. A
// disconnect during the SQL read invalidates even a covering observation.
func (r *rawProcess) sample(ctx context.Context, standby *restoreCluster, stream *reverseStream) (reverseSample, error) {
	var s reverseSample
	if stream != nil {
		s.ack = stream.ack.Load()
	}
	db := &workerCluster{restoreCluster: standby}
	row, err := db.sql(ctx, "SELECT encode(data,'hex') FROM shards WHERE shard_id=1")
	if err != nil {
		return s, err
	}
	data, err := hex.DecodeString(row)
	var shard pb.ShardInfo
	if err != nil || proto.Unmarshal(data, &shard) != nil {
		return s, fmt.Errorf("invalid standby shard 1")
	}
	scopes := shard.QueueStates[3].GetReaderStates()[1<<32|1].GetScopes()
	if len(scopes) != 1 {
		return s, fmt.Errorf("expected one reverse reader scope, got %d", len(scopes))
	}
	s.persisted = scopes[0].GetRange().GetInclusiveMin().GetTaskId()
	s.fresh = stream != nil && r.live.Load() == stream
	return s, nil
}

func (r *rawProcess) heldTarget(ctx context.Context, standby *restoreCluster, run string) error {
	return awaitRestore(ctx, "reverse termination held", func(call context.Context) error {
		id, observed := r.task.Load(), r.run.Load()
		if id <= 0 || observed == nil || *observed != run || r.ack.Load() <= 0 {
			return fmt.Errorf("waiting for reverse task for run %s and current acknowledgement", run)
		}
		s, err := r.sample(call, standby, r.live.Load())
		if err != nil {
			return err
		}
		if !s.fresh || s.ack <= 0 {
			return fmt.Errorf("reverse stream changed while held")
		}
		if s.ready(id) || s.ack > id || s.persisted > id {
			standby.terminal.unsafe.Store(true)
		}
		fmt.Printf("reverse held target=%d ack=%d persisted=%d ready=%t\n", id, s.ack, s.persisted, s.ready(id))
		return nil
	})
}

func (r *rawProcess) waitCover(ctx context.Context, standby *restoreCluster, target int64) (*reverseStream, error) {
	var owner *reverseStream
	err := awaitRestore(ctx, "reverse failback ready", func(call context.Context) error {
		owner = r.live.Load()
		s, err := r.sample(call, standby, owner)
		if err != nil {
			return err
		}
		if !s.ready(target) {
			return fmt.Errorf("target=%d fresh=%t ack=%d persisted=%d", target, s.fresh, s.ack, s.persisted)
		}
		fmt.Printf("reverse ready pid=%d target=%d ack=%d persisted=%d\n", r.cmd.Process.Pid, target, s.ack, s.persisted)
		return nil
	})
	return owner, err
}

func (r *rawProcess) checkReconnect(ctx context.Context, standby *restoreCluster) error {
	target := r.task.Load()
	if target <= 0 || standby.terminal.unsafe.Load() {
		return fmt.Errorf("unsafe held reverse target %d", target)
	}
	prior, err := r.sample(ctx, standby, r.prior)
	if err != nil || prior.ack <= 0 || prior.fresh || prior.ready(target) {
		return fmt.Errorf("invalid pre-outage control target=%d sample=%+v: %v", target, prior, err)
	}
	fmt.Printf("reverse pre-outage target=%d ack=%d fresh=false ready=false\n", target, prior.ack)
	old, err := r.waitCover(ctx, standby, target)
	if err != nil {
		return err
	}
	if r.targets[0] != 0 {
		if err := r.waitAll(ctx, standby, false); err != nil {
			return err
		}
	}
	if err := r.stop(); err != nil {
		return err
	}
	// Both numbers cover the exact target. The stream that acknowledged it
	// has exited, so a numeric comparison alone would give a false positive.
	stale, err := r.sample(ctx, standby, old)
	if err != nil || stale.ready(target) || stale.fresh || stale.ack <= target || stale.persisted <= target {
		return fmt.Errorf("invalid stale control target=%d sample=%+v: %v", target, stale, err)
	}
	fmt.Printf("reverse stale target=%d ack=%d persisted=%d ready=false\n", target, stale.ack, stale.persisted)
	if err := r.start(ctx, standby.terminal); err != nil {
		return err
	}
	if _, err := r.waitCover(ctx, standby, target); err != nil {
		return err
	}
	if r.targets[0] != 0 {
		if err := r.waitAll(ctx, standby, false); err != nil {
			return err
		}
	}
	stale, err = r.sample(ctx, standby, old)
	if err != nil || stale.ready(target) || stale.fresh {
		return fmt.Errorf("old stream accepted after reconnect: %+v %v", stale, err)
	}
	standby.reverse.firstID.Store(target)
	return standby.reverse.checks[0]()
}
