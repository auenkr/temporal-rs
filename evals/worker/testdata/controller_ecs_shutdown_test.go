package ecsprobe

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func shutdownBoundaries(t *testing.T, ctx context.Context, root, addr string, env []string, query func(string) string, cluster func(string), work func(string, string, string, int)) {
	admissionTable(query)
	const state = `SELECT row_to_json(a)::text FROM eval_admission a`
	launch := func(s *supervisor, kind string) int {
		s.send(kind)
		response := s.read()
		require.True(t, strings.HasPrefix(response, "child="))
		pid, err := strconv.Atoi(strings.TrimPrefix(response, "child="))
		require.NoError(t, err)
		return pid
	}
	for i, stage := range []string{"wait", "outage", "reply", "ambiguous"} {
		settings := append([]string{}, env...)
		endpoint := addr
		var lost <-chan bool
		if stage == "reply" {
			var closeBridge func()
			endpoint, lost, closeBridge = claimBridge(t, root, 0, true)
			defer closeBridge()
		}
		interrupted := stage == "wait" || stage == "ambiguous"
		if interrupted {
			settings = append(settings, "EXIT_AFTER_WAIT=1")
		}
		owner := newSupervisor(t, ctx, endpoint, settings...)
		owner.expect("acquire", "ok")
		// Use stock Go for the faulting SQL bridge so only the release inserts a row.
		kind := "go"
		if stage == "ambiguous" {
			kind = "rust"
		}
		pid := launch(owner, kind)
		fd, err := unix.PidfdOpen(pid, 0)
		require.NoError(t, err)
		defer unix.Close(fd)
		token := strings.Split(query(`SELECT owner||'|'||epoch FROM eval_admission WHERE child_pending`), "|")
		require.Len(t, token, 2)
		if stage == "ambiguous" {
			work("ecs", "unknown-shutdown", "example", 7)
		} else {
			work("go", "shutdown-"+stage, "independent", 6-i)
		}
		const claimSQL = `SELECT target,owner,operation FROM eval_ecs_claims`
		claim := query(claimSQL)
		if stage == "ambiguous" {
			require.Contains(t, claim, "unknown-shutdown")
		} else {
			require.Empty(t, claim)
		}
		if interrupted {
			owner.send("stop")
			require.Error(t, owner.cmd.Wait())
			require.Equal(t, 85, owner.cmd.ProcessState.ExitCode())
		} else {
			owner.expect("stop", "ok")
		}
		poll := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		n, err := unix.Poll(poll, 1000)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.NotZero(t, poll[0].Revents&unix.POLLIN)
		if stage == "outage" {
			cluster("stop-cutover")
			owner.expect("release", "unavailable")
			owner.join()
			cluster("restart-cutover")
		}
		if stage == "reply" {
			owner.expect("release", "unavailable")
			owner.join()
			select {
			case <-lost:
				t.Log("withheld release INSERT completion through idle ReadyForQuery")
			case <-time.After(time.Second):
				t.Fatal("missing lost acknowledgement")
			}
		}
		recovery := newSupervisor(t, ctx, addr, "RECOVER_OWNER="+token[0], "RECOVER_EPOCH="+token[1])
		peer := newSupervisor(t, ctx, addr, env...)
		if stage != "reply" {
			peer.expect("acquire", "denied")
			require.Equal(t, "0", query(`SELECT count(*) FROM eval_releases WHERE epoch=`+token[1]))
		}
		if interrupted {
			recovery.expect("recover", "denied")
			require.Equal(t, token[1], query(`UPDATE eval_admission SET child_pending=false,child_pid=NULL WHERE child_pending AND owner='`+token[0]+`' AND epoch=`+token[1]+` AND child_pid=`+strconv.Itoa(pid)+` RETURNING epoch`))
			peer.expect("acquire", "denied")
		}
		if stage == "ambiguous" {
			recovery.expect("recover", "denied")
			recovery.expect("recover", "denied")
			peer.expect("acquire", "denied")
			require.Equal(t, claim, query(claimSQL))
			recovery.join()
			peer.join()
			t.Log("ambiguous shutdown remains blocked")
			continue
		}
		if stage != "reply" {
			recovery.expect("recover", "ok")
		} else {
			require.Equal(t, token[0], query(`SELECT owner FROM eval_releases WHERE epoch=`+token[1]))
		}
		peer.expect("acquire", "ok")
		launch(peer, "rust")
		before := query(state)
		for j := 0; j < 2; j++ {
			recovery.expect("recover", "already-released")
			require.Equal(t, before, query(state))
		}
		peer.expect("check", "ok")
		if stage == "reply" {
			work("ecs", "after-release", "independent", 3)
		}
		peer.expect("stop", "ok")
		peer.expect("release", "ok")
		peer.join()
		recovery.join()
		require.Equal(t, strconv.Itoa((i+1)*2), query(`SELECT count(*) FROM eval_releases`))
		t.Logf("shutdown stage=%s epoch=%s replacement unchanged after two replays", stage, token[1])
	}
}
