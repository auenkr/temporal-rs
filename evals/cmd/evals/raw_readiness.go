package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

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
	low            int64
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
		if len(r.probes) > 0 {
			if err := r.checkOutageProbes(ctx, standby, false, 0); err != nil {
				return err
			}
			if os.Getenv("RAW_LOW_WAVES") == "true" {
				if err := r.reportCatchup(); err != nil {
					return err
				}
			}
		}
		if err := r.bootstrap.verify(ctx, r.captured.Load(), r.tailState.Load(), r.midState.Load()); err != nil {
			return err
		}
		if os.Getenv("RAW_LOW_WAVES") == "true" {
			now := time.Now().UnixMilli()
			fmt.Printf("LOW timing middleReleaseToDrainMs=%d finalReleaseToDrainMs=%d totalMs=%d\n", now-r.released[0], now-r.released[2], now-r.firstWave)
		}
	}
	if os.Getenv("RAW_TERMINAL_SHAPES") == "true" {
		if err := r.replayTerminalProbes(ctx); err != nil {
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
	if len(r.probes) > 0 {
		if err := r.checkOutageProbes(ctx, standby, false, 0); err != nil {
			return err
		}
	}
	if os.Getenv("RAW_CANCEL_WORK") == "true" {
		if err := r.replayTerminalProbes(ctx); err != nil {
			return err
		}
	}
	if err := r.checkSender(standby, "reconnect"); err != nil {
		return err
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
	if os.Getenv("RAW_SWAP_RECEIVER") == "true" {
		both := os.Getenv("RAW_SWAP_BOTH") == "true"
		first := os.Getenv("RAW_SENDER_FIRST") == "true"
		if both && first {
			if err := r.swapSender(ctx, standby, early, target); err != nil {
				return err
			}
		}
		if err := r.swapDuringOutage(ctx, standby, early, target, s.persisted); err != nil {
			return err
		}
		if both && !first {
			if os.Getenv("RAW_SWAP_TO_RUST") != "true" {
				early, target = false, r.task.Load()
			}
			if err := r.swapSender(ctx, standby, early, target); err != nil {
				return err
			}
		}
	}
	if len(r.probes) > 0 {
		if err := r.checkOutageProbes(ctx, standby, true, r.task.Load()); err != nil {
			return err
		}
	}
	if os.Getenv("RAW_MULTI_BLOCK") == "true" {
		return nil // staggerProbes restored all three sources.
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

func (r *rawProcess) releasePredecessors(ctx context.Context) error {
	if err := r.bootstrap.verifyFirst(ctx, false); err != nil {
		return err
	}
	if _, err := r.input.Write([]byte{2}); err != nil {
		return err
	}
	if r.bootstrap.middle != nil {
		if err := r.bootstrap.verifyFirst(ctx, true); err != nil {
			return err
		}
		_, err := r.input.Write([]byte{3})
		return err
	}
	return nil
}

func (r *rawProcess) checkSender(standby *restoreCluster, stage string) error {
	if os.Getenv("RAW_FIXED_GO") != "true" && os.Getenv("RAW_SWAP_BOTH") != "true" {
		return nil
	}
	if r.sender == "" {
		r.sender = "go"
		if os.Getenv("RAW_FIXED_GO") != "true" {
			r.sender = "rust"
		}
	}
	if r.senderPID <= 0 || standby.peers[0] == nil || standby.peers[0].Process.Pid != r.senderPID {
		return fmt.Errorf("sender changed during %s", stage)
	}
	if _, err := verifiedExecutable(r.senderPID, r.sender); err != nil {
		return err
	}
	fmt.Printf("bootstrap sender=%s stage=%s pid=%d\n", r.sender, stage, r.senderPID)
	return nil
}

func (r *rawProcess) swapDuringOutage(ctx context.Context, standby *restoreCluster, early bool, target, before int64) error {
	if err := r.checkSender(standby, "outage"); err != nil {
		return err
	}
	b := r.bootstrap
	from, to := "go", "go"
	if early {
		from = "rust"
	}
	if os.Getenv("RAW_SWAP_TO_RUST") == "true" {
		to = "rust"
	}
	old := b.receiver.peers[0]
	if _, err := verifiedExecutable(old.Process.Pid, from); err != nil {
		return err
	}
	if err := stopRestoreServer(old); err != nil {
		return fmt.Errorf("graceful outage shutdown: %w", err)
	}
	b.receiver.peers[0] = nil
	stopped, err := r.sample(ctx, standby, nil)
	if err != nil || before <= 0 || stopped.persisted < before || stopped.persisted > target || r.maxLow.Load() > target {
		return fmt.Errorf("unsafe stopped receiver before=%d stopped=%d target=%d: %v", before, stopped.persisted, target, err)
	}
	r.swapReady.Store(false)
	if _, err := r.input.Write([]byte{5}); err != nil {
		return err
	}
	if err := awaitRestore(ctx, "outage receiver stopped", func(context.Context) error {
		if !r.swapReady.Load() || r.live.Load() != nil {
			return fmt.Errorf("waiting for previous stream to close")
		}
		return nil
	}); err != nil {
		return err
	}
	next, err := b.receiver.launch(ctx, os.Getenv(strings.ToUpper(to)+"_SERVER"), "outage-receiver", "history")
	if err != nil {
		return err
	}
	b.receiver.peers[0] = next
	if _, err := verifiedExecutable(next.Process.Pid, to); err != nil || next.Process.Pid == old.Process.Pid {
		return fmt.Errorf("wrong replacement History: %v", err)
	}
	fmt.Printf("bootstrap swap %s->%s pid=%d->%d before=%d stopped=%d blocked=%d\n", from, to, old.Process.Pid, next.Process.Pid, before, stopped.persisted, target)
	if err := awaitRestore(ctx, "automatic LOW redelivery", func(context.Context) error {
		if _, ok := r.redeliver.Load(target); !ok {
			return fmt.Errorf("waiting for original task %d", target)
		}
		return nil
	}); err != nil {
		return err
	}
	if early && to == "go" {
		if err := r.releasePredecessors(ctx); err != nil {
			return err
		}
		target = r.task.Load()
	}
	if err := awaitRestore(ctx, "replacement blocked on middle", func(context.Context) error {
		failure := r.failed.Load()
		if _, ok := r.redeliver.Load(target); !ok || failure == nil || failure.Run != b.middle.run.RunId {
			return fmt.Errorf("waiting for replacement middle request and task %d", target)
		}
		return nil
	}); err != nil {
		return err
	}
	if early && to == "rust" {
		if err := b.absent(ctx); err != nil {
			return err
		}
	} else if err := b.verifyFirst(ctx, true); err != nil {
		return err
	}
	after, err := r.sample(ctx, standby, r.live.Load())
	if err != nil || after.persisted < stopped.persisted || after.persisted > target || r.maxLow.Load() > target {
		return fmt.Errorf("unsafe replacement persisted=%d target=%d low=%d: %v", after.persisted, target, r.maxLow.Load(), err)
	}
	fmt.Printf("bootstrap automatic replacement %s->%s blocked=%d persisted=%d maxLow=%d sourceStillUnavailable=true\n", from, to, target, after.persisted, r.maxLow.Load())
	return r.checkSender(standby, "replacement")
}

// Leave the receiver and relay running. Only the sender's own reader may
// supply the blocked task again after the new History process takes over.
func (r *rawProcess) swapSender(ctx context.Context, standby *restoreCluster, absent bool, target int64) error {
	if err := r.checkSender(standby, "sender-stop"); err != nil {
		return err
	}
	from, to := r.sender, "go"
	receiverRust := os.Getenv("RAW_SWAP_TO_RUST") == "true"
	cross := os.Getenv("RAW_CROSS_SWAP") == "true"
	if receiverRust != cross {
		to = "rust"
	}
	if cross && (from == to || receiverRust == (os.Getenv("RAW_BOOTSTRAP_RUST_RECEIVER") == "true")) {
		return fmt.Errorf("invalid opposite-direction sender %s->%s", from, to)
	}
	before, err := r.sample(ctx, standby, r.live.Load())
	if err != nil || before.persisted <= 0 || before.persisted > target || r.maxLow.Load() > target {
		return fmt.Errorf("unsafe sender before=%d target=%d: %v", before.persisted, target, err)
	}
	old := standby.peers[0]
	if err := stopRestoreServer(old); err != nil {
		return fmt.Errorf("graceful sender shutdown: %w", err)
	}
	standby.peers[0] = nil
	stopped, err := r.sample(ctx, standby, nil)
	if err != nil || stopped.persisted < before.persisted || stopped.persisted > target || r.maxLow.Load() > target {
		return fmt.Errorf("unsafe sender stopped=%d target=%d: %v", stopped.persisted, target, err)
	}
	r.swapReady.Store(false)
	if _, err := r.input.Write([]byte{5}); err != nil {
		return err
	}
	if err := awaitRestore(ctx, "sender exit observed", func(context.Context) error {
		if !r.swapReady.Load() {
			return fmt.Errorf("waiting for relay stream boundary")
		}
		return nil
	}); err != nil {
		return err
	}
	next, err := standby.launch(ctx, os.Getenv(strings.ToUpper(to)+"_SERVER"), "outage-sender", "history")
	if err != nil {
		return err
	}
	standby.peers[0] = next
	r.sender, r.senderPID = to, next.Process.Pid
	if r.senderPID == old.Process.Pid {
		return fmt.Errorf("unchanged sender PID")
	}
	if err := r.checkSender(standby, "sender-start"); err != nil {
		return err
	}
	fmt.Printf("bootstrap sender swap %s->%s pid=%d->%d before=%d stopped=%d blocked=%d\n", from, to, old.Process.Pid, r.senderPID, before.persisted, stopped.persisted, target)
	if err := awaitRestore(ctx, "sender automatic LOW redelivery", func(context.Context) error {
		failure := r.failed.Load()
		if _, ok := r.redeliver.Load(target); !ok || failure == nil || failure.Run != r.bootstrap.middle.run.RunId {
			return fmt.Errorf("waiting for sender task %d and failed middle read", target)
		}
		return nil
	}); err != nil {
		return err
	}
	if absent {
		if err := r.bootstrap.absent(ctx); err != nil {
			return err
		}
	} else if err := r.bootstrap.verifyFirst(ctx, true); err != nil {
		return err
	}
	after, err := r.sample(ctx, standby, r.live.Load())
	if err != nil || after.persisted < stopped.persisted || after.persisted > target || r.maxLow.Load() > target {
		return fmt.Errorf("unsafe sender persisted=%d target=%d maxLow=%d: %v", after.persisted, target, r.maxLow.Load(), err)
	}
	event, _ := r.redeliver.Load(target)
	fmt.Printf("bootstrap automatic sender %s->%s stream=%d blocked=%d persisted=%d maxLow=%d sourceStillUnavailable=true\n", from, to, event.(*rawReport).Stream, target, after.persisted, r.maxLow.Load())
	return nil
}
