package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"sync/atomic"

	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Stream numbers restart at one in a fresh relay process. Pointer identity
// distinguishes those generations as well as reconnects within one process.
type reverseStream struct {
	positions atomic.Pointer[[2]int64]
	id        int32
	ack       atomic.Int64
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
	s.persisted, err = reverseNext(shard.QueueStates[3].GetReaderStates()[1<<32|1])
	if err != nil {
		return s, err
	}
	s.fresh = stream != nil && r.live.Load() == stream
	return s, nil
}

// A single scope is valid only in a single-stack fixture. A truncated
// tiered reader must never silently downgrade to single-stack coverage.
func reverseNext(reader *pb.QueueReaderState) (int64, error) {
	want := 1
	if os.Getenv("RAW_TIERED") == "true" {
		want = 3
	}
	if len(reader.GetScopes()) != want {
		return 0, fmt.Errorf("expected %d reverse scopes, got %d", want, len(reader.GetScopes()))
	}
	return durableNext(reader)
}

// Mutate only private copies of a covering SQL observation, keeping the
// live wire acknowledgement fixed so it cannot hide a lagging reader.
func checkScopeCopies(reader *pb.QueueReaderState, sample reverseSample, target int64) error {
	for _, index := range []int{1, 2} {
		copyReader := proto.Clone(reader).(*pb.QueueReaderState)
		copyReader.Scopes[index].Range.InclusiveMin.TaskId = target
		if _, err := reverseNext(copyReader); err == nil {
			return fmt.Errorf("accepted inconsistent overall position with lane %d behind", index)
		}
		copyReader.Scopes[0].Range.InclusiveMin.TaskId = target
		next, err := reverseNext(copyReader)
		sample.persisted = next
		if err != nil || next != target || sample.ready(target) {
			return fmt.Errorf("invalid lag control lane=%d next=%d: %v", index, next, err)
		}
		copyReader.Scopes[index].Range.InclusiveMin.TaskId = target + 1
		copyReader.Scopes[0].Range.InclusiveMin.TaskId = target + 1
		sample.persisted, err = reverseNext(copyReader)
		if err != nil || !sample.ready(target) {
			return fmt.Errorf("lane %d failed to recover: %v", index, err)
		}
	}
	for _, scopes := range [][]*pb.QueueSliceScope{nil, reader.Scopes[:1], reader.Scopes[:2], {reader.Scopes[0], nil, reader.Scopes[2]}, {reader.Scopes[0], reader.Scopes[1], reader.Scopes[2], reader.Scopes[2]}} {
		if _, err := reverseNext(&pb.QueueReaderState{Scopes: scopes}); err == nil {
			return fmt.Errorf("accepted incomplete or ambiguous tiered scopes")
		}
	}
	return nil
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
	if r.bootstrap != nil {
		if err := r.bootstrap.verify(ctx, r.captured.Load(), r.tailState.Load(), r.midState.Load()); err != nil {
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

// Rust reads missing ancestors before installing the tail. Go first needs the
// middle history when applying its own LOW frame. Keep the outage active until
// the receiver actually requests that run, then check the blocked LOW cursor.
func (r *rawProcess) restoreMiddle(ctx context.Context, standby *restoreCluster, early bool) error {
	b := r.bootstrap
	if err := awaitRestore(ctx, "middle history outage", func(context.Context) error {
		if r.failed.Load() == nil {
			return fmt.Errorf("waiting for failed middle read")
		}
		return nil
	}); err != nil {
		return err
	}
	failure := r.failed.Load()
	if failure.Run != b.middle.run.RunId || (early && failure.ID != 0) {
		return fmt.Errorf("unexpected middle read run=%s end=%d", failure.Run, failure.ID)
	}
	target := r.task.Load()
	if early {
		target = r.tailID.Load()
		if err := b.absent(ctx); err != nil {
			return err
		}
	} else if err := b.verifyFirst(ctx, true); err != nil {
		return err
	}
	s, err := r.sample(ctx, standby, r.live.Load())
	low := r.maxLow.Load()
	if err != nil || (!early && !s.fresh) || low <= 0 || low > target || s.ack > target || s.persisted > target {
		return fmt.Errorf("middle outage advanced blocked LOW target=%d low=%d sample=%+v: %v", target, low, s, err)
	}
	if _, err := r.input.Write([]byte{4}); err != nil {
		return err
	}
	return awaitRestore(ctx, "middle history recovery", func(context.Context) error {
		recovered := r.recovered.Load()
		if recovered == nil || recovered.Run != failure.Run || recovered.ID < 1 {
			return fmt.Errorf("waiting for successful middle retry")
		}
		fmt.Printf("bootstrap middle outage early=%t end=%d failures=%d target=%d maxLow=%d persisted=%d restored=true\n", early, failure.ID, recovered.ID, target, low, s.persisted)
		return nil
	})
}
