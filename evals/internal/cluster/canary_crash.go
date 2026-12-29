package cluster

import (
	"fmt"
	"syscall"
)

// CrashCanaryService checks the kernel wait status of the exact child that
// CrashService reaped before the canary starts the next implementation.
func (c *Cluster) CrashCanaryService(service string) (int, error) {
	p := c.processes[service]
	if p == nil {
		return 0, fmt.Errorf("%s is not running", service)
	}
	if err := c.CrashService(service); err != nil {
		return 0, err
	}
	state := p.cmd.ProcessState
	if state == nil || state.Pid() != p.cmd.Process.Pid {
		return 0, fmt.Errorf("missing child exit for %s", service)
	}
	status, ok := state.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		return 0, fmt.Errorf("%s pid %d unexpected exit %v", service, state.Pid(), state)
	}
	return state.Pid(), nil
}
