package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
)

const liveKey = "handover-arrival"

type liveArrivals struct {
	request chan chan string
	done    chan error
	runs    []client.WorkflowRun
	count   int
}

func (b *reconnectBatch) liveCount() int {
	if b.streaming() {
		if late := b.fair.eviction.late; late != nil && late.live != nil {
			return late.live.count
		}
	}
	return 0
}

// Keep submitting independently of resolver convergence. A barrier tags
// the next submission, never one already in flight before the phase.
func (l *liveArrivals) produce(ctx context.Context, b *reconnectBatch, finish <-chan struct{}) error {
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for len(l.runs) < 160 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		var mark chan string
		select {
		case mark = <-l.request:
		case <-finish:
			// Preserve the separate final receipt that triggers cleanup.
			if len(l.runs)%batchPollers == 0 {
				return nil
			}
		default:
		}
		id := uuid.NewString()
		run, err := b.submitFair(ctx, id, liveKey)
		if err != nil {
			return err
		}
		l.runs = append(l.runs, run)
		if mark != nil {
			mark <- id
		}
	}
	return fmt.Errorf("handover exceeded live arrival cap")
}

func (l *liveArrivals) barrier(ctx context.Context, queue, phase string) error {
	mark := make(chan string, 1)
	select {
	case l.request <- mark:
	case <-ctx.Done():
		return ctx.Err()
	case err := <-l.done:
		return err
	}
	var id string
	select {
	case id = <-mark:
	case <-ctx.Done():
		return ctx.Err()
	case err := <-l.done:
		return err
	}
	return eventually(ctx, 10*time.Second, func() error {
		// UUID generated above. Require durable admission on this private queue.
		n, err := chainSQL(ctx, queue, fmt.Sprintf(`SELECT count(*) FROM tasks_v2
 WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0
 AND position(convert_to('%s','UTF8') IN data)>0;`, id))
		if err != nil || n != "1" {
			return fmt.Errorf("live %s receipt rows=%s err=%v", phase, n, err)
		}
		fmt.Printf("live admission phase=%s id=%s\n", phase, dispatchKey(id))
		return nil
	})
}

func (b *reconnectBatch) replaceWithArrivals(ctx context.Context, pending map[string]client.WorkflowRun) error {
	late := b.fair.eviction.late
	l := late.live
	l.request = make(chan chan string)
	l.done = make(chan error, 1)
	finish := make(chan struct{})
	producer, cancel := context.WithCancel(ctx)
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		l.done <- l.produce(producer, b, finish)
	}()
	defer func() {
		cancel()
		<-joined
	}()
	if err := l.barrier(ctx, b.queue, "before"); err != nil {
		return err
	}
	if err := late.replace(ctx); err != nil {
		return err
	}
	if err := l.barrier(ctx, b.queue, "after"); err != nil {
		return err
	}
	close(finish)
	if err := <-l.done; err != nil {
		return err
	}
	l.count = len(l.runs)
	for _, run := range l.runs {
		b.runs = append(b.runs, run)
		b.fair.keys[run.GetID()] = liveKey
		pending[run.GetID()] = run
	}
	if err := eventually(ctx, 15*time.Second, func() error {
		_, _, err := b.fairSnapshot(ctx, pending)
		return err
	}); err != nil {
		return err
	}
	fmt.Printf("live arrivals=%d pending=%d\n", l.count, len(pending))
	return nil
}
