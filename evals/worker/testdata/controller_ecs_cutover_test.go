package ecsprobe

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Only the ready process keeps stdin open. A denial never starts stock Go.
func readiness(t *testing.T, ctx context.Context, addr, lock, want string) func() {
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_PROBE"), "--ignored", "--exact", "deployment::ecs_loopback::cutover_ready", "--nocapture")
	cmd.Env = []string{"PG_CLAIMS=" + addr, "CUTOVER_LOCK=" + lock}
	cmd.Dir = t.TempDir()
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	defer func() {
		if want != "ready" {
			in.Close()
		}
	}()
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
	scan := bufio.NewScanner(out)
	result := ""
	for scan.Scan() {
		if _, v, ok := strings.Cut(scan.Text(), "cutover="); ok {
			result = v
			break
		}
	}
	require.Equal(t, want, result)
	t.Logf("readiness pid=%d cutover=%s", cmd.Process.Pid, result)
	finish := func() {
		for scan.Scan() {
		}
		require.NoError(t, scan.Err())
		require.NoError(t, cmd.Wait())
	}
	if result != "ready" {
		finish()
		return nil
	}
	return func() { _, err := in.Write([]byte{1}); require.NoError(t, err); in.Close(); finish() }
}
