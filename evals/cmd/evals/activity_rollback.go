package main

import (
	"context"
	"fmt"
	"time"
)

func (c *restoreCluster) stopThroughRetry(ctx context.Context, timing *retryTiming) (func() error, error) {
	for index, peer := range c.peers {
		args := peer.Args
		if len(args) != 7 || args[5] != "--service" || args[6] != "history" {
			continue
		}
		if err := stopRestoreServer(peer); err != nil {
			return nil, fmt.Errorf("stop temporary History: %w", err)
		}
		c.peers[index] = nil
		if !time.Now().Before(timing.due) {
			return nil, fmt.Errorf("temporary History stopped too late")
		}
		fmt.Printf("temporary History stopped pid=%d remaining=%s\n", peer.Process.Pid, time.Until(timing.due))
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Until(timing.due.Add(2 * time.Second))):
		}
		info, err := timing.state(ctx)
		if err != nil || info.Attempt != 2 || info.StartedEventId != 0 || info.Stamp != 1 || !info.ScheduledTime.AsTime().Equal(timing.due) {
			return nil, fmt.Errorf("pending retry changed during outage: %v", err)
		}
		return func() error {
			replacement, err := c.launch(ctx, peer.Path, "rollback-passive", "history")
			if err == nil {
				c.peers[index] = replacement
				fmt.Printf("passive History restarted pid=%d\n", replacement.Process.Pid)
			}
			return err
		}, nil
	}
	return nil, fmt.Errorf("expected a separate temporary History process")
}
