"""Pause the launcher's own Worker, then require explicit permission to kill it."""
from stock_query_restart import edit

launcher = 'cmd/canary-cluster/main.go'
edit(launcher, '"os/exec"', '"os/exec"\n"syscall"')
edit(launcher, 'pid, err := c.CrashCanaryService("worker")', '''
    source := c.PIDs()["worker"]
    if source <= 1 { return fmt.Errorf("missing source PID") }
    if err := syscall.Kill(source, syscall.SIGSTOP); err != nil {return err}
    if err := os.WriteFile(filepath.Join(dir,prefix+"pause.request"),nil,0600); err != nil {return err}
    if err := wait(prefix+"allow.kill"); err != nil {return err}
    if c.PIDs()["worker"] != source {return fmt.Errorf("source changed during pause")}
    pid, err := c.CrashCanaryService("worker")''')
