package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	tq "go.temporal.io/api/taskqueue/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
)

// Exercise the unmodified recipient. Poll cancellation is host-wide by worker
// key, but removing the identity from history requires each partition.
func checkRustRecipient(ctx context.Context, root, child pollProbe, pid int, remote []*queue.TaskQueuePartition) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	second := child
	second.queue = &tq.TaskQueue{Name: fmt.Sprintf("/_sys/%s/%d", root.queue.Name, remote[1].GetNormalPartitionId())}
	probes := []pollProbe{root, child, second}
	target, survivor := uuid.NewString(), uuid.NewString()
	start := func(worker string, group []pollProbe) ([]<-chan error, error) {
		var calls []<-chan error
		for _, p := range group {
			ch, err := p.start(ctx, uuid.NewString(), worker)
			if err != nil {
				return nil, fmt.Errorf("register %s: %w", p.queue.Name, err)
			}
			calls = append(calls, ch)
		}
		return calls, nil
	}
	pending := func(calls []<-chan error) error {
		for i, ch := range calls {
			select {
			case err := <-ch:
				return fmt.Errorf("%s ended early: %v", probes[i].queue.Name, err)
			default:
			}
		}
		return nil
	}
	finish := func(worker string, calls []<-chan error) error {
		for i, ch := range calls {
			if err := awaitEmptyPoll(ch); err != nil {
				return fmt.Errorf("%s: %w", probes[i].queue.Name, err)
			}
			if err := probes[i].history(ctx, worker, false); err != nil {
				return err
			}
		}
		return nil
	}
	calls, err := start(target, probes)
	if err != nil {
		return err
	}
	// Mirror the healthy worker in the retained Go-peer runs.
	healthy, err := start(survivor, probes[:2])
	if err != nil {
		return err
	}
	if err := pending(calls); err != nil {
		return err
	}
	if err := pending(healthy); err != nil {
		return err
	}
	if err := root.shutdown(ctx, target, 3); err != nil {
		return fmt.Errorf("grouped shutdown: %w", err)
	}
	if err := finish(target, calls); err != nil {
		return err
	}
	for range 2 {
		if err := root.shutdown(ctx, target, 0); err != nil {
			return err
		}
	}
	for _, p := range probes[1:] {
		late, stop := context.WithTimeout(ctx, 6*time.Second)
		started := time.Now()
		err := p.poll(late, uuid.NewString(), target)
		stop()
		if err != nil || time.Since(started) > 2*time.Second {
			return fmt.Errorf("late poll %s: %v", p.queue.Name, err)
		}
	}
	for _, p := range probes[:2] {
		if err := p.history(ctx, survivor, true); err != nil {
			return err
		}
	}
	if err := pending(healthy); err != nil {
		return err
	}
	if err := root.shutdown(ctx, survivor, 2); err != nil {
		return fmt.Errorf("healthy shutdown: %w", err)
	}
	if err := finish(survivor, healthy); err != nil {
		return err
	}
	fmt.Printf("recipient %s peer=%d queue=%s children=1,%d counts=3/0/0 healthy=2 late=2\n",
		root.kind, pid, root.queue.Name, remote[1].GetNormalPartitionId())
	return nil
}
