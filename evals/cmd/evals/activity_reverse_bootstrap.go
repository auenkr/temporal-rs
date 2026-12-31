package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type reverseBootstrap struct {
	first, denied chan struct{}
	firstOnce     sync.Once
	deniedOnce    sync.Once
	restarted     atomic.Bool
	missing       atomic.Bool
}

func (b *reverseBootstrap) admit(ctx context.Context) error {
	phase, err := standbyHeartbeatSQL(ctx, `SELECT CASE WHEN initialized THEN 'established'
WHEN NOT EXISTS (SELECT 1 FROM replication_tasks WHERE shard_id=1)
AND NOT EXISTS (SELECT 1 FROM executions WHERE shard_id=1) THEN 'fresh'
ELSE 'unsafe' END FROM eval_reverse_subscription`)
	if err != nil {
		return err
	}
	if phase == "fresh" {
		fmt.Println("reverse bootstrap fresh isolated subscription, no executions or backlog")
		return nil
	}
	if phase != "established" {
		return fmt.Errorf("unproven reverse subscription %q", phase)
	}
	next, err := reverseReaderNext(ctx)
	if b.missing.Load() {
		next, err = 0, fmt.Errorf("injected missing reverse reader")
	}
	if err != nil || next <= 0 {
		if b.missing.Load() {
			b.deniedOnce.Do(func() {
				fmt.Println("reverse bootstrap denied missing established reader before upstream open")
				close(b.denied)
			})
		}
		return fmt.Errorf("unsafe reverse checkpoint %d: %v", next, err)
	}
	fmt.Printf("reverse bootstrap established checkpoint=%d\n", next)
	return nil
}

func (b *reverseBootstrap) initialize(ctx context.Context, owner *restoreCluster) error {
	select {
	case <-b.first:
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(60 * time.Second):
		return fmt.Errorf("no first reverse ACK")
	}
	index, prior := owner.standaloneHistory()
	if prior == nil {
		return fmt.Errorf("expected isolated bootstrap History")
	}
	if err := killUpdateReceiver(prior); err != nil {
		return err
	}
	owner.peers[index] = nil
	if next, err := reverseReaderNext(ctx); err != errMissingQueue && err != errMissingReader {
		return fmt.Errorf("unexpected reader before first ACK: %d %v", next, err)
	}
	if err := b.admit(ctx); err != nil {
		return err
	}
	fmt.Println("reverse bootstrap History killed before first ACK, admission still closed")
	b.restarted.Store(true)
	peer, err := owner.launch(ctx, prior.Path, "bootstrap-restart", "history")
	if err != nil {
		return err
	}
	owner.peers[index] = peer
	return awaitRestore(ctx, "reverse bootstrap durable before workflow admission", func(call context.Context) error {
		next, err := reverseReaderNext(call)
		if err != nil || next <= 0 {
			return fmt.Errorf("waiting for reverse reader %d: %v", next, err)
		}
		result, err := standbyHeartbeatSQL(call, `UPDATE eval_reverse_subscription SET initialized=true
WHERE NOT EXISTS (SELECT 1 FROM replication_tasks WHERE shard_id=1)
AND NOT EXISTS (SELECT 1 FROM executions WHERE shard_id=1) RETURNING initialized`)
		if err != nil || result != "t" {
			return fmt.Errorf("cannot seal subscription %q: %v", result, err)
		}
		return nil
	})
}
