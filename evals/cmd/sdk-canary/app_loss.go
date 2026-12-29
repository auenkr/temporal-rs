package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"

	enum "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/encoding/protojson"
)

func appLoss() bool { return os.Getenv("CANARY_APP_LOSS") == "true" }

func appIdentity(pid int) string { return fmt.Sprintf("sdk-app-%d", pid) }

// Only the child polls. Keep the original disabled control available.
func runApp(c client.Client) error {
	options := worker.Options{Identity: appIdentity(os.Getpid())}
	if !appDefaults() {
		worker.SetStickyWorkflowCacheSize(0)
		options.DisableEagerActivities = true
	}
	w := worker.New(c, "sdk-canary", options)
	w.RegisterWorkflow(Root)
	w.RegisterWorkflow(Child)
	w.RegisterActivity(Retry)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	_, err := io.Copy(io.Discard, os.Stdin)
	return err
}

type pickup struct {
	Workflow, Run, Activity, Identity string
	Attempt                           int32
	PID                               int
}

func lostWorkerActivity(ctx context.Context, info activity.Info, value string) (string, error) {
	if value != os.Getenv("CANARY_APP_ROUND") || fmt.Sprint(info.Attempt) != os.Getenv("CANARY_APP_ATTEMPT") {
		return "", fmt.Errorf("wrong application pickup for %s attempt %d", value, info.Attempt)
	}
	p := pickup{info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID, appIdentity(os.Getpid()), info.Attempt, os.Getpid()}
	if appDefaults() {
		dispatchRecord(map[string]any{"kind": "callback", "token": fingerprint(info.TaskToken), "pickup": p})
	}
	dir := filepath.Join(os.Args[2], "application")
	name := fmt.Sprintf("%s-%d.json", value, info.Attempt)
	if err := write(dir, name, p); err != nil {
		return "", err
	}
	if info.Attempt == 1 {
		<-ctx.Done()
		return "", ctx.Err()
	}
	return value + "/attempt-2", nil
}

type appProcess struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
}

func startApp(ctx context.Context, id string, attempt int) (*appProcess, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, exe, os.Args[1:]...)
	cmd.Env = append(os.Environ(), "CANARY_APP_ROUND="+id, fmt.Sprintf("CANARY_APP_ATTEMPT=%d", attempt))
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		stdin.Close()
		return nil, err
	}
	fmt.Printf("application %s attempt=%d pid=%d\n", id, attempt, cmd.Process.Pid)
	dir := filepath.Join(os.Args[2], "application")
	if err := write(dir, fmt.Sprintf("%s-pid-%d.json", id, attempt), cmd.Process.Pid); err != nil {
		stdin.Close()
		cmd.Wait()
		return nil, err
	}
	return &appProcess{cmd, stdin}, nil
}

func (a *appProcess) stop() {
	if a != nil && a.cmd.ProcessState == nil {
		a.stdin.Close()
		a.cmd.Wait()
	}
}

func (a *appProcess) crash(ctx context.Context, c client.Client, dir, id, run string) error {
	dir = filepath.Join(dir, "application")
	pid := a.cmd.Process.Pid
	var p pickup
	if err := poll(ctx, func() error {
		b, err := os.ReadFile(filepath.Join(dir, id+"-1.json"))
		if err != nil {
			return err
		}
		return json.Unmarshal(b, &p)
	}); err != nil {
		return err
	}
	if p.Activity == "" || p != (pickup{id, run, p.Activity, appIdentity(pid), 1, pid}) {
		return fmt.Errorf("wrong application witness: %+v", p)
	}
	desc, err := c.DescribeWorkflowExecution(ctx, id, run)
	if err != nil {
		return err
	}
	if len(desc.PendingActivities) != 1 || desc.WorkflowExecutionInfo.GetExecution().GetRunId() != run {
		return fmt.Errorf("missing open activity %s", id)
	}
	pending := desc.PendingActivities[0]
	if pending.ActivityId != p.Activity || pending.Attempt != 1 || pending.State != enum.PENDING_ACTIVITY_STATE_STARTED {
		return fmt.Errorf("unexpected pending activity %v", pending)
	}
	raw, err := protojson.Marshal(desc)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, id+"-describe.json"), raw, 0600); err != nil {
		return err
	}
	if err := a.cmd.Process.Kill(); err != nil {
		return err
	}
	err = a.cmd.Wait()
	if _, ok := err.(*exec.ExitError); !ok || a.cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		return fmt.Errorf("missing SIGKILL for %d: %v", pid, err)
	}
	fmt.Printf("reaped application pid=%d run=%s signal=SIGKILL\n", pid, run)
	return write(dir, id+"-death.json", map[string]any{"pickup": p, "signal": "SIGKILL"})
}
