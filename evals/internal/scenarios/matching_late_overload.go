package scenarios

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"go.temporal.io/sdk/client"
	persistence "go.temporal.io/server/api/persistence/v1"
)

const (
	lateWave     = 8
	lateStart    = probeEnd - 2 + lateWave*(batchPollers+1)
	lateReceipts = refillAfter + lateWave*batchPollers
)

type lateOverload struct {
	live     *liveArrivals
	replace  func(context.Context) error
	inserted [2]time.Time
	ack      cleanupLevel
	counts   map[string]int64
}

func (b *reconnectBatch) insertAndReplace(ctx context.Context, pending map[string]client.WorkflowRun) error {
	f := b.fair
	e := f.eviction
	late := e.late
	if len(b.runs) != lateStart || len(pending) != lateStart-lateReceipts || late.replace == nil {
		return fmt.Errorf("invalid late insertion submitted=%d pending=%d", len(b.runs), len(pending))
	}
	// Wait without polling. The next write samples the live counters after
	// the normal one-minute timer (10% jitter), including all 40 hot additions.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(68 * time.Second):
	}
	for i, key := range []string{e.evicted, "fresh"} {
		if err := b.appendRuns(ctx, 1); err != nil {
			return err
		}
		run := b.runs[lateStart+i]
		id := run.GetID()
		pending[id] = run
		if err := eventually(ctx, 10*time.Second, func() error {
			_, _, err := b.fairSnapshot(ctx, pending)
			return err
		}); err != nil {
			return err
		}
		late.inserted[i] = time.Now()
		level := f.levels[id]
		if f.keys[id] != key || level.id <= e.lastHot || level.pass != 1000 && (i == 0 || !f.validLatePass(level.pass)) {
			return fmt.Errorf("unexpected late allocation %s at %v", key, level)
		}
		e.lastHot = level.id
		fmt.Printf("late insert key=%s weight=%g receipts=%d pending=%d level=%v\n", key, f.weight(key), lateReceipts, len(pending), level)
	}
	if late.live != nil {
		return b.replaceWithArrivals(ctx, pending)
	}
	if err := late.replace(ctx); err != nil {
		return err
	}
	// Every pending row, including both probes, must survive unchanged.
	_, _, err := b.fairSnapshot(ctx, pending)
	return err
}

func (f *fairCleanup) validLatePass(pass int64) bool {
	stride := int64(1000 / f.weight("fresh"))
	seed := pass - stride
	return seed == 1000 || seed == 2000 || seed == f.last.pass
}

func (f *fairCleanup) checkLateCheckpoint(phase string, info *persistence.TaskQueueInfo, ack cleanupLevel) error {
	e := f.eviction
	late := e.late
	if len(info.Subqueues) == 0 || ack.pass != 1000 || ack.id == 0 {
		return fmt.Errorf("%s invalid late checkpoint ack=%v", phase, ack)
	}
	// The returning key ties the minimum. It triggers migration but does
	// not displace a retained key. The fresh probe follows that sample.
	want := maps.Clone(e.departed)
	want[e.retained] += 1000
	want["promoted"] = 2000 * (hotExtra + 2 + lateWave*(batchPollers+1))
	entries := info.Subqueues[0].GetTopKFairnessCounts()
	got := make(map[string]int64)
	for _, entry := range entries {
		got[entry.Key] = entry.Count
	}
	if len(entries) != counterLimit || !maps.Equal(got, want) {
		return fmt.Errorf("%s invalid late counters entries=%d hot=%d retained=%d", phase, len(entries), got["promoted"], got[e.retained])
	}
	if phase == "late-stop" {
		late.ack, late.counts = ack, got
	} else if ack != late.ack || !maps.Equal(got, late.counts) {
		return errors.New("late checkpoint changed before polling resumed")
	}
	fmt.Printf("%s ack=%v counters=%d hot=%d\n", phase, ack, len(got), got["promoted"])
	return nil
}
