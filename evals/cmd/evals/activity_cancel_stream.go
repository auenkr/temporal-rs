package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type cancelStreamTrace struct {
	mode    string
	hold    atomic.Bool
	release chan struct{}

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

func (t *cancelStreamTrace) recoverTerminal(ctx context.Context, f *continuityFixture, passive *restoreCluster) error {
	run := f.inflight.execution
	task, err := f.reverseHistoryTask(ctx, run, 11, 14)
	if err != nil {
		return err
	}
	next, readerErr := reverseReaderNext(ctx)
	fmt.Printf("cancel durable task=%d events=[11,14) next=%d readerErr=%v\n", task, next, readerErr)
	if t.mode == "durable" && (readerErr != nil || next <= 0 || next > task) {
		return fmt.Errorf("unsafe restart checkpoint %d for task %d: %v", next, task, readerErr)
	}
	if t.mode != "ready" {
		close(t.release)
	}
	var previous int32
	for round := 1; round <= 2; round++ {
		err := awaitRestoreFor(ctx, 45*time.Second, "reverse cancellation checkpoint", func(call context.Context) error {
			t.mu.Lock()
			stream, ack, delivered := t.stream, t.ack, t.deliveries[task]
			t.mu.Unlock()
			if stream <= previous || ack <= task {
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
		t.mu.Unlock()
		h, err := fullLocalHistory(call, passive.workflow, f.name, run)
		if err != nil {
			return err
		}
		if delivered != 1 || len(h.Events) != 13 || (t.mode == "durable" && (readerErr != nil || next <= task)) {
			return fmt.Errorf("cancel recovery incomplete task=%d durable=%d readerErr=%v delivered=%d passive=%d", task, next, readerErr, delivered, len(h.Events))
		}
		return f.checkCanceledHistory(call, passive)
	})
}
