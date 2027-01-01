package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
)

type cancelStreamTrace struct {
	low       cancelLow
	mode      string
	hold      atomic.Bool
	release   chan struct{}
	bootstrap *reverseBootstrap

	mu         sync.Mutex
	stream     int32
	cancel     context.CancelFunc
	ack        int64
	deliveries map[int64]int
}

func (t *cancelStreamTrace) open(cancel context.CancelFunc) int32 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stream++
	t.cancel, t.ack = cancel, 0
	fmt.Printf("cancel reverse stream=%d mode=%s\n", t.stream, t.mode)
	return t.stream
}

func (t *cancelStreamTrace) disconnect() (int32, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.cancel == nil {
		return 0, fmt.Errorf("no reverse cancellation stream")
	}
	t.cancel()
	return t.stream, nil
}

func (t *cancelStreamTrace) acknowledge(stream int32, base, high int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if ack := max(base, high); t.stream == stream && ack > t.ack {
		t.ack = ack
		fmt.Printf("cancel reverse stream=%d base=%d high=%d\n", stream, base, high)
	}
}

func (t *cancelStreamTrace) deliver(stream int32, run string, task int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.deliveries == nil {
		t.deliveries = make(map[int64]int)
	}
	t.deliveries[task]++
	fmt.Printf("cancel delivery stream=%d run=%s task=%d\n", stream, run, task)
}

func (t *cancelStreamTrace) recoverTerminal(ctx context.Context, f *continuityFixture, passive, owner *restoreCluster) error {
	run := f.inflight.execution
	task, err := f.reverseHistoryTask(ctx, run, 11, 14)
	if err != nil {
		return err
	}
	next, readerErr := reverseReaderNext(ctx)
	fmt.Printf("cancel durable task=%d events=[11,14) next=%d readerErr=%v\n", task, next, readerErr)
	durable := t.mode == "durable" || t.bootstrap != nil
	if durable && (readerErr != nil || next <= 0 || next > task) {
		return fmt.Errorf("unsafe restart checkpoint %d for task %d: %v", next, task, readerErr)
	}
	if t.mode == "bootstrap" {
		t.bootstrap.missing.Store(true)
	}
	if mappedLow() {
		t.low.high.Store(task)
	}
	if t.mode == "runtime" && os.Getenv("RESTORE_RUST_PEERS") == "matching_both" {
		if err := withoutReverseReader(ctx, false, func() error {
			close(t.release)
			return awaitRestoreFor(ctx, 20*time.Second, "Rust rejected warm reconnect with terminal backlog", func(call context.Context) error {
				log, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", "standby-canceled-restart.log"))
				if err != nil || !strings.Contains(string(log), "Rejected unsafe replication reconnect") {
					return fmt.Errorf("waiting for warm rejection: %v", err)
				}
				h, err := fullLocalHistory(call, passive.workflow, f.name, run)
				t.mu.Lock()
				defer t.mu.Unlock()
				if err != nil || len(h.GetEvents()) != 10 || t.ack > task || len(t.deliveries) != 0 {
					return fmt.Errorf("unexpected progress during checkpoint loss: %v", err)
				}
				return nil
			})
		}); err != nil {
			return err
		}
		if unackedHigh() {
			t.bootstrap.pauseSibling.Store(false)
		}
	} else if t.mode != "ready" {
		close(t.release)
	}
	if t.mode == "bootstrap" {
		select {
		case <-t.bootstrap.denied:
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(30 * time.Second):
			return fmt.Errorf("missing checkpoint not rejected")
		}
		h, err := fullLocalHistory(ctx, passive.workflow, f.name, run)
		if err != nil || len(h.GetEvents()) != 10 {
			return fmt.Errorf("passive changed during checkpoint loss: %v", err)
		}
		t.bootstrap.missing.Store(false)
	}
	var previous int32
	cutoff := task
	want := 1
	if mappedLow() {
		if err := t.low.restart(ctx, owner, passive, f); err != nil {
			return err
		}
		cutoff, want = t.low.hsm.Load(), 2
		if fresh := t.low.fresh.Load(); fresh != nil {
			cutoff, want = fresh.task.Load(), 3
		}
		if fresh := t.low.migration.Load(); fresh != nil {
			cutoff, want = fresh.hsm.Load().SourceTaskId, 3
		}
	}
	for round := 1; round <= 2; round++ {
		err := awaitRestoreFor(ctx, 45*time.Second, "reverse cancellation checkpoint", func(call context.Context) error {
			t.mu.Lock()
			stream, ack, delivered := t.stream, t.ack, t.deliveries[task]
			t.mu.Unlock()
			if stream <= previous || ack <= cutoff {
				return fmt.Errorf("stream=%d previous=%d ack=%d task=%d", stream, previous, ack, task)
			}
			h, err := fullLocalHistory(call, passive.workflow, f.name, run)
			if err != nil {
				return err
			}
			next, readerErr := reverseReaderNext(call)
			fmt.Printf("cancel checkpoint round=%d stream=%d ack=%d task=%d delivered=%d passive=%d durable=%d readerErr=%v\n", round, stream, ack, task, delivered, len(h.Events), next, readerErr)
			return nil
		})
		if err != nil {
			return err
		}
		if round == 1 {
			previous, err = t.disconnect()
			if err != nil {
				return err
			}
		}
	}
	return awaitRestoreFor(ctx, 45*time.Second, "complete cancellation after reconnect", func(call context.Context) error {
		next, readerErr := reverseReaderNext(call)
		t.mu.Lock()
		delivered := t.deliveries[task]
		unique := len(t.deliveries)
		migration := t.deliveries[t.low.task.Load()]
		freshCount := t.deliveries[cutoff]
		if fresh := t.low.migration.Load(); fresh != nil {
			freshCount = t.deliveries[fresh.history.Load().SourceTaskId]
		}
		t.mu.Unlock()
		if fresh := t.low.migration.Load(); fresh != nil {
			var expected int32
			if partialLow() && !fresh.replayHistory() {
				expected = 1
			} else if os.Getenv("CANCEL_REMAINING") == "low" {
				expected = 2
			}
			if fresh.replays.Load() != expected || freshCount != 1+int(expected)/2 || unique != want {
				return fmt.Errorf("fresh LOW replays=%d expected=%d history deliveries=%d", fresh.replays.Load(), expected, freshCount)
			}
			fmt.Printf("fresh LOW replays=%d history deliveries=%d\n", expected, freshCount)
		}
		if fresh := t.low.fresh.Load(); fresh != nil {
			expected := 1
			if os.Getenv("CANCEL_REMAINING") == "high" {
				expected++
			}
			if freshCount != expected || unique != want {
				return fmt.Errorf("fresh deliveries=%d expected=%d distinct=%d", freshCount, expected, unique)
			}
			if err := fresh.check(call, f.name, owner, passive); err != nil {
				return err
			}
			fmt.Printf("fresh task=%d deliveries=%d stable request IDs and histories\n", cutoff, freshCount)
		}
		if mappedLow() && (migration != 1 || t.low.hsmCount.Load() != 1 || t.low.invalid.Load()) {
			return fmt.Errorf("migration delivery history=%d HSM=%d invalid=%t", migration, t.low.hsmCount.Load(), t.low.invalid.Load())
		}
		if t.bootstrap != nil && (unique > want || t.bootstrap.wrongShard.Load()) {
			return fmt.Errorf("unexpected reverse history deliveries: %d distinct tasks", unique)
		}
		h, err := fullLocalHistory(call, passive.workflow, f.name, run)
		if err != nil {
			return err
		}
		wantHigh := 1
		if unackedHigh() {
			wantHigh = 2
			if t.low.returned.Load() && os.Getenv("CANCEL_REMAINING") == "high" {
				wantHigh++
			}
		}
		if delivered != wantHigh || len(h.Events) != 13 || (durable && (readerErr != nil || next <= cutoff)) {
			return fmt.Errorf("cancel recovery incomplete task=%d durable=%d readerErr=%v delivered=%d passive=%d", task, next, readerErr, delivered, len(h.Events))
		}
		if swapLow() {
			after, err := f.callbackTree(call, passive)
			if err != nil || !proto.Equal(after, t.low.passive) {
				return fmt.Errorf("passive callback HSM changed after replay: %v %v", after, err)
			}
			fmt.Println("passive callback HSM and local request ID unchanged after reconnect")
		}
		return f.checkCanceledHistory(call, passive)
	})
}
