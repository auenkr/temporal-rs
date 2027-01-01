package ecsprobe

import (
	"bufio"
	"context"
	"fmt"
	"github.com/jackc/pgx/v5"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Distinct local files, working directories, processes and database sessions.
type supervisor struct {
	t   *testing.T
	cmd *exec.Cmd
	in  io.WriteCloser
	out *bufio.Scanner
}

func newSupervisor(t *testing.T, ctx context.Context, addr string, env ...string) *supervisor {
	return supervisorVersion(t, ctx, addr, "supervise_cutover", env...)
}
func supervisorVersion(t *testing.T, ctx context.Context, addr, version string, env ...string) *supervisor {
	s := beginSupervisor(t, ctx, addr, version, env...)
	require.Equal(t, "online", s.read())
	return s
}
func beginSupervisor(t *testing.T, ctx context.Context, addr, version string, env ...string) *supervisor {
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_PROBE"), "--ignored", "--exact", "deployment::ecs_loopback::"+version, "--nocapture")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Dir = t.TempDir()
	lock := cmd.Dir + "/dispatch.lock"
	require.NoError(t, os.WriteFile(lock, nil, 0600))
	cmd.Env = append([]string{"PG_CLAIMS=" + addr, "CUTOVER_LOCK=" + lock}, env...)
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	s := &supervisor{t, cmd, in, bufio.NewScanner(out)}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
	return s
}
func (s *supervisor) read() string {
	for s.out.Scan() {
		if _, status, ok := strings.Cut(s.out.Text(), "supervisor="); ok {
			s.t.Logf("supervisor pid=%d result=%s", s.cmd.Process.Pid, status)
			return status
		}
	}
	s.t.Fatal("missing supervisor response")
	return ""
}
func (s *supervisor) send(command string) {
	s.t.Logf("supervisor pid=%d command=%s", s.cmd.Process.Pid, command)
	_, err := fmt.Fprintln(s.in, command)
	require.NoError(s.t, err)
}
func (s *supervisor) expect(command, want string) {
	s.send(command)
	require.Equal(s.t, want, s.read())
}
func (s *supervisor) join() {
	s.in.Close()
	for s.out.Scan() {
	}
	require.NoError(s.t, s.out.Err())
	require.NoError(s.t, s.cmd.Wait())
}
func admissionTable(query func(string) string) {
	legacyAdmissionTable(query)
	query(`CREATE TABLE eval_releases(epoch bigint PRIMARY KEY,owner text NOT NULL)`)
}
func legacyAdmissionTable(query func(string) string) {
	query(`CREATE TABLE eval_admission(singleton boolean PRIMARY KEY CHECK(singleton),epoch bigint NOT NULL,owner text,backend int,child_pending boolean NOT NULL DEFAULT false,child_pid bigint CHECK(child_pid IS NULL OR child_pending)); INSERT INTO eval_admission(singleton,epoch) VALUES(true,0)`)
}
func supervisedHandoff(t *testing.T, ctx context.Context, addr string, query func(string) string, cluster func(string), work func(*supervisor, int)) {
	admissionTable(query)
	a, b := newSupervisor(t, ctx, addr), newSupervisor(t, ctx, addr)
	// Hold the row so both sessions are verifiably queued before either wins.
	barrier, err := pgx.Connect(ctx, "postgres://postgres@"+addr+"/postgres?sslmode=disable")
	require.NoError(t, err)
	defer barrier.Close(ctx)
	tx, err := barrier.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT * FROM eval_admission FOR UPDATE")
	require.NoError(t, err)
	a.send("acquire")
	b.send("acquire")
	deadline := time.Now().Add(2 * time.Second)
	for query(`SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'UPDATE eval_admission SET owner=%' AND wait_event_type='Lock'`) != "2" {
		require.True(t, time.Now().Before(deadline))
		time.Sleep(20 * time.Millisecond)
	}
	t.Log("both admission updates waiting on locks")
	require.NoError(t, tx.Commit(ctx))
	x, y := a.read(), b.read()
	require.ElementsMatch(t, []string{"ok", "denied"}, []string{x, y})
	if x != "ok" {
		a, b = b, a
	}
	const state = `SELECT owner||'|'||epoch||'|'||backend FROM eval_admission`
	// No Worker is launched during either fault. Only the harness may reset a
	// stranded admission after joining its owner and checking the exact epoch.
	reset := func(epoch string, prior string) {
		require.Equal(t, prior, query(state))
		require.Equal(t, epoch, query(`UPDATE eval_admission SET owner=NULL,backend=NULL WHERE epoch=`+epoch+` AND NOT child_pending AND owner IS NOT NULL AND NOT EXISTS (SELECT FROM eval_ecs_claims) RETURNING epoch`))
		t.Logf("explicit reset after join epoch=%s", epoch)
	}
	first := query(state)
	require.NotEmpty(t, first)
	require.Equal(t, "t", query(`SELECT pg_terminate_backend(backend) FROM eval_admission`))
	a.expect("check", "unavailable")
	a.join()
	b.expect("acquire", "denied")
	reset("1", first)
	b.expect("acquire", "ok")
	second := query(state)
	cluster("stop-cutover")
	b.expect("check", "unavailable")
	b.join()
	cluster("restart-cutover")
	c, d := newSupervisor(t, ctx, addr), newSupervisor(t, ctx, addr)
	c.expect("acquire", "denied")
	reset("2", second)
	c.expect("acquire", "ok")
	d.expect("acquire", "denied")
	work(c, 4)
	c.expect("release", "ok")
	d.expect("acquire", "ok")
	c.expect("check", "denied")
	c.expect("release", "denied")
	work(d, 2)
	d.expect("release", "ok")
	require.Equal(t, "4", query(`SELECT epoch FROM eval_admission WHERE owner IS NULL AND backend IS NULL`))
	c.join()
	d.join()
}
