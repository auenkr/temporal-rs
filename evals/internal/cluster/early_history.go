package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// StartHistoryOffline observes a single launch while the fixture holds SQL down.
func (c *Cluster) StartHistoryOffline(ctx context.Context, impl string, hold time.Duration) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("ROLLING_EARLY") != "1" ||
		c.secondFrontend == "" || c.processes["history"] != nil || (impl != Go && impl != Rust) {
		return fmt.Errorf("expected isolated early History recovery")
	}
	c.cfg.Impl["history"] = impl
	start := time.Now()
	if err := c.launch("history"); err != nil {
		return err
	}
	p := c.processes["history"]
	pid := p.cmd.Process.Pid
	observed := map[string]int{}
	target := health["history"]
	for time.Since(start) < hold {
		probe, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		err := withConn(target.address, func(conn *grpc.ClientConn) error {
			reply, err := healthpb.NewHealthClient(conn).Check(probe, &healthpb.HealthCheckRequest{Service: target.name})
			if err == nil {
				observed[reply.GetStatus().String()]++
			}
			return err
		})
		cancel()
		if err != nil {
			observed["unreachable"]++
		}
		if observed["SERVING"] != 0 {
			return fmt.Errorf("History served while PostgreSQL was down: %v", observed)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	fmt.Printf("offline history=%s pid=%d health=%v\n", impl, pid, observed)
	select {
	case <-p.done:
		fmt.Printf("early exit code=%d after-ms=%d\n", p.cmd.ProcessState.ExitCode(), p.exited.Sub(start).Milliseconds())
	default:
		fmt.Println("early History still running at end of outage")
	}
	return nil
}

// FinishHistoryStartup allows a second launch only after a verified child exit.
func (c *Cluster) FinishHistoryStartup(ctx context.Context) error {
	p := c.processes["history"]
	if p == nil {
		return fmt.Errorf("no early History child")
	}
	impl := c.cfg.Impl["history"]
	start := time.Now()
	restarted := false
	if err := c.waitFor(ctx, c.probe); err != nil {
		var exit *ExitError
		if !errors.As(err, &exit) || exit.Service != "history" || exit.ExitCode <= 0 {
			return err
		}
		fmt.Printf("early History failed: %v\n", exit)
		delete(c.processes, "history")
		if err := c.RecoverHistory(ctx, impl); err != nil {
			return err
		}
		restarted = true
	}
	pid := c.PIDs()["history"]
	if restarted != (pid != p.cmd.Process.Pid) {
		return fmt.Errorf("unexpected History restart identity")
	}
	fmt.Printf("ready history=%s pid=%d restarted=%t wait-ms=%d\n", impl, pid, restarted, time.Since(start).Milliseconds())
	return nil
}
