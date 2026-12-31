package cluster

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// VerifyFrontendStartup uses the disposable Actions bootstrap gates. Keep the
// same live peers across runs and use unique gate files for each process.
func (c *Cluster) VerifyFrontendStartup(ctx context.Context) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("CHASM_STARTUP") != "true" {
		return fmt.Errorf("frontend startup requires instrumented Actions binaries")
	}
	if err := c.StopService("frontend"); err != nil {
		return err
	}
	for _, impl := range []string{Go, Rust} {
		for _, mode := range []string{"release", "fail", "shutdown"} {
			if err := c.frontendStartupCase(ctx, impl, mode); err != nil {
				return fmt.Errorf("%s frontend %s: %w", impl, mode, err)
			}
		}
	}
	return c.checkRunning()
}

func (c *Cluster) frontendStartupCase(ctx context.Context, impl, mode string) error {
	const service = "frontend"
	dir, err := os.MkdirTemp(c.cfg.LogDir, impl+"-"+mode+"-")
	if err != nil {
		return err
	}
	gate := filepath.Join(dir, "action")
	c.cfg.Impl[service] = impl
	if c.cfg.ServiceEnv == nil {
		c.cfg.ServiceEnv = make(map[string][]string)
	}
	env := c.cfg.ServiceEnv[service]
	c.cfg.ServiceEnv[service] = append(append([]string{}, env...), "EVALS_FRONTEND_GATE="+gate)
	err = c.launch(service)
	c.cfg.ServiceEnv[service] = env
	if err != nil {
		return err
	}
	p := c.processes[service]
	err = c.waitFor(ctx, func(ctx context.Context) error {
		log, err := os.ReadFile(p.logPath)
		if err != nil || !strings.Contains(string(log), "eval-bootstrap-held") {
			return fmt.Errorf("waiting for bootstrap gate: %v", err)
		}
		return withConn(FrontendAddress, func(conn *grpc.ClientConn) error {
			_, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: health[service].name})
			return err
		})
	})
	if err != nil {
		return err
	}
	// Require explicit NOT_SERVING responses. A refused connection or an
	// unregistered health service is not evidence of the readiness contract.
	err = withConn(FrontendAddress, func(conn *grpc.ClientConn) error {
		client := healthpb.NewHealthClient(conn)
		for i := 0; i < 21; i++ {
			call, cancel := context.WithTimeout(ctx, time.Second)
			resp, err := client.Check(call, &healthpb.HealthCheckRequest{Service: health[service].name})
			cancel()
			if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
				return fmt.Errorf("held health sample %d: %v %v", i, resp, err)
			}
			if i < 20 {
				time.Sleep(50 * time.Millisecond)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	start := time.Now()
	if mode != "shutdown" {
		if err := os.WriteFile(gate, []byte(mode), 0600); err != nil {
			return err
		}
	}
	switch mode {
	case "release":
		if err := c.waitFor(ctx, func(ctx context.Context) error { return probeHealth(ctx, service) }); err != nil {
			return err
		}
		if err := c.StopService(service); err != nil {
			return err
		}
	case "shutdown":
		// StopService sends SIGTERM and requires exit 0 within stopTimeout.
		// Never release the gate, even while the service drains.
		if err := c.StopService(service); err != nil {
			return err
		}
	case "fail":
		select {
		case <-p.done:
			delete(c.processes, service)
		case <-time.After(stopTimeout):
			return fmt.Errorf("bootstrap failure did not terminate frontend")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	data, err := os.ReadFile(p.logPath)
	if err != nil {
		return err
	}
	log := string(data)
	served := strings.Index(log, "eval-publishing-serving")
	released := strings.Index(log, "eval-bootstrap-released")
	code := p.cmd.ProcessState.ExitCode()
	if mode == "release" {
		if released < 0 || served <= released || strings.Count(log, "eval-publishing-serving") != 1 {
			return fmt.Errorf("invalid release/serving order: %d/%d", released, served)
		}
	} else if served >= 0 || released >= 0 {
		return fmt.Errorf("unexpected release or serving: %d/%d", released, served)
	}
	if mode == "fail" && (code <= 0 || !strings.Contains(log, "eval-bootstrap-failure") || !strings.Contains(log, "failed to start ringpop")) {
		return fmt.Errorf("unexpected bootstrap exit %d: %s", code, tail(log, 1600))
	}
	fmt.Printf("Frontend startup verified impl=%s mode=%s pid=%d held_not_serving=21 served=%t exit=%d action_to_exit=%s\n",
		impl, mode, p.cmd.Process.Pid, served >= 0, code, time.Since(start))
	return nil
}
