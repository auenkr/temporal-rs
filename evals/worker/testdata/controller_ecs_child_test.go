package ecsprobe

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Adopt a real orphan so only a successful wait on the exact child can
// authorize the fixture's explicit recovery step. Never infer exit from EOF.
func childLifecycle(t *testing.T, ctx context.Context, addr string, env []string, query func(string) string, ambiguous bool, work func(string, string, string, int)) {
	require.NoError(t, unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0))
	defer unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 0, 0, 0, 0)
	admissionTable(query)
	a, b := newSupervisor(t, ctx, addr, env...), newSupervisor(t, ctx, addr, env...)
	launch := func(s *supervisor, kind string) int {
		s.send(kind)
		result := s.read()
		require.True(t, strings.HasPrefix(result, "child="))
		pid, err := strconv.Atoi(strings.TrimPrefix(result, "child="))
		require.NoError(t, err)
		require.Greater(t, pid, 1)
		s.expect("release", "denied")
		s.expect(kind, "denied")
		return pid
	}
	a.expect("acquire", "ok")
	pid := launch(a, "rust")
	work("ecs", "initial", "example", 7)
	owner, peer := a, b
	if !ambiguous {
		a.expect("stop", "ok")
		a.expect("release", "ok")
		b.expect("acquire", "ok")
		a.expect("go", "denied")
		pid = launch(b, "go")
		work("go", "confirmed", "example", 4)
		b.expect("stop", "ok")
		b.expect("release", "ok")
		a.expect("acquire", "ok")
		launch(a, "rust")
		work("ecs", "return", "independent", 5)
		a.expect("stop", "ok")
		a.expect("release", "ok")
		b.expect("acquire", "ok")
		pid = launch(b, "go")
		work("go", "before-exit", "independent", 4)
		owner, peer = b, a
	}
	const row = `SELECT owner||'|'||epoch FROM eval_admission WHERE child_pending`
	token := query(row)
	require.NotEmpty(t, token)
	parts := strings.Split(token, "|")
	require.Len(t, parts, 2)
	claim := query(`SELECT target,owner,operation FROM eval_ecs_claims`)
	if ambiguous {
		require.Contains(t, claim, "initial")
	} else {
		require.Empty(t, claim)
	}
	fd, err := unix.PidfdOpen(pid, 0)
	require.NoError(t, err)
	defer unix.Close(fd)
	reaped := false
	defer func() {
		if !reaped {
			unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0)
		}
	}()
	require.NoError(t, owner.cmd.Process.Kill())
	require.Error(t, owner.cmd.Wait())
	peer.expect("acquire", "denied")
	var status unix.WaitStatus
	waited, err := unix.Wait4(pid, &status, unix.WNOHANG, nil)
	require.NoError(t, err)
	require.Zero(t, waited)
	recoverOwner := func() string {
		return query(`UPDATE eval_admission SET owner=NULL,backend=NULL WHERE owner='` + parts[0] + `' AND epoch=` + parts[1] + ` AND NOT child_pending AND NOT EXISTS(SELECT FROM eval_ecs_claims) RETURNING epoch`)
	}
	require.Empty(t, recoverOwner())
	require.Equal(t, token, query(row))
	t.Logf("supervisor exited, adopted child %d alive, recovery refused", pid)
	if !ambiguous {
		work("go", "orphan", "independent", 2)
	}
	require.NoError(t, unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0))
	waited, err = unix.Wait4(pid, &status, 0, nil)
	require.NoError(t, err)
	require.Equal(t, pid, waited)
	require.True(t, status.Signaled())
	require.Equal(t, unix.SIGKILL, status.Signal())
	reaped = true
	t.Logf("confirmed child shutdown pid=%d epoch=%s", pid, parts[1])
	peer.expect("acquire", "denied")
	require.Equal(t, parts[1], query(`UPDATE eval_admission SET child_pending=false,child_pid=NULL WHERE child_pending AND owner='`+parts[0]+`' AND epoch=`+parts[1]+` RETURNING epoch`))
	peer.expect("acquire", "denied")
	if ambiguous {
		require.Empty(t, recoverOwner())
		peer.expect("acquire", "denied")
		require.Equal(t, claim, query(`SELECT target,owner,operation FROM eval_ecs_claims`))
		peer.join()
		return
	}
	require.Equal(t, parts[1], recoverOwner())
	peer.expect("acquire", "ok")
	launch(peer, "rust")
	work("ecs", "recovered", "example", 3)
	work("ecs", "other", "independent", 1)
	peer.expect("stop", "ok")
	peer.expect("release", "ok")
	peer.join()
}
