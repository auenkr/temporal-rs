package cluster

import (
	"context"
	"fmt"
	"os"
	"time"
)

// ObserveHistoryReady is overlaid only in the first-read diagnostic. Both
// Frontends must observe removal, and both must converge again after sampling.
func (c *Cluster) ObserveHistoryReady(ctx context.Context, impl string, observe func(time.Time)) error {
	if c.secondFrontend == "" {
		return fmt.Errorf("missing second frontend")
	}
	if err := c.StopService("history"); err != nil {
		return err
	}
	if err := c.waitFor(ctx, func(ctx context.Context) error { return c.probeFrontendPair(ctx, false) }); err != nil {
		return err
	}
	c.cfg.Impl["history"] = impl
	launch := time.Now()
	if err := c.launch("history"); err != nil {
		return err
	}
	pid := c.PIDs()["history"]
	actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return err
	}
	expected, err := os.Stat(c.cfg.Binaries[impl])
	if err != nil {
		return err
	}
	if !os.SameFile(actual, expected) {
		return fmt.Errorf("unexpected History binary at PID %d", pid)
	}
	wait, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()
	for {
		if err := c.checkRunning(); err != nil {
			return err
		}
		attempt, done := context.WithTimeout(wait, time.Second)
		err := probeHealth(attempt, "history")
		ready := time.Now()
		done()
		if err == nil {
			observe(ready)
			fmt.Printf("%s History launch to SERVING %s\n", impl, ready.Sub(launch))
			if ready.Sub(launch) < 5*time.Second {
				return fmt.Errorf("%s History served before Go stabilization interval", impl)
			}
			return c.waitFor(ctx, c.probe)
		}
		select {
		case <-wait.Done():
			return fmt.Errorf("History health: %w", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
}
