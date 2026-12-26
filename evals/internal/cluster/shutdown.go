package cluster

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"syscall"
	"time"
)

func (c *Cluster) waitForExit(service string, p *process, started time.Time) error {
	goHistory := service == "history" && c.cfg.Impl[service] == Go
	trace := goHistory && os.Getenv("EVALS_SCENARIO") == "heartbeat_graceful"
	var sample <-chan time.Time
	if trace {
		sample = time.After(3 * time.Second)
		defer func() {
			fmt.Printf("history SIGTERM frontend=%s matching=%s pid=%d elapsed=%s exit=%s log=%s\n", c.cfg.Impl["frontend"], c.cfg.Impl["matching"], p.cmd.Process.Pid, time.Since(started), p.cmd.ProcessState, p.logPath)
		}()
	}
	timeout := stopTimeout
	if goHistory {
		// Ringpop serviceResolver.Stop can hold listenerLock while waiting a
		// minute for refreshRingWorker. Allow Go to release it and exit itself.
		timeout = time.Minute + 15*time.Second
	}
	deadline := time.After(timeout)
	for {
		select {
		case <-p.done:
			return nil
		case <-sample:
			sample = nil
			if err := captureShutdown(p.logPath + ".stacks"); err != nil {
				fmt.Printf("History shutdown profile: %v\n", err)
			}
		case <-deadline:
			if trace {
				// The deadline has already failed. Preserve Go stacks even if pprof stopped.
				_ = p.cmd.Process.Signal(syscall.SIGQUIT)
				select {
				case <-p.done:
				case <-time.After(5 * time.Second):
					_ = p.cmd.Process.Kill()
					<-p.done
				}
			} else {
				_ = p.cmd.Process.Kill()
				<-p.done
			}
			return fmt.Errorf("%s failed to exit within %s of SIGTERM", service, timeout)
		}
	}
}

func captureShutdown(path string) error {
	client := &http.Client{Timeout: 2 * time.Second}
	res, err := client.Get("http://127.0.0.1:16060/debug/pprof/goroutine?debug=2")
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("goroutine profile: %s", res.Status)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0600)
}
