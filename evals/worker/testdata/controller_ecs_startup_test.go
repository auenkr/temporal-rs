package ecsprobe

import (
	"context"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"os"
	"strconv"
	"strings"
	"testing"
)

// All supervised children inherit a dedicated process group. The subreaper
// can check that group even when no PID reached the supervisor's caller.
func startupBoundaries(t *testing.T, ctx context.Context, addr string, env []string, query func(string) string, work func(string, string, string, int)) {
	require.NoError(t, unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0))
	defer unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 0, 0, 0, 0)
	admissionTable(query)
	peer := newSupervisor(t, ctx, addr, env...)
	for _, stage := range []string{"reserved", "pending", "failed", "spawned", "registered", "ambiguous"} {
		fault := stage
		if stage == "ambiguous" {
			fault = "spawned"
		}
		settings := append([]string{}, env...)
		if stage == "failed" {
			settings[0] = "GO_PROBE=" + t.TempDir() + "/absent"
		}
		owner := newSupervisor(t, ctx, addr, append(settings, "STARTUP_FAULT="+fault)...)
		group := owner.cmd.Process.Pid
		owner.expect("acquire", "ok")
		peer.expect("acquire", "denied")
		if stage == "reserved" {
			require.NoError(t, owner.cmd.Process.Kill())
			require.Error(t, owner.cmd.Wait())
		} else if stage == "failed" {
			owner.expect("go", "spawn-failed")
			owner.join()
		} else {
			kind := "go"
			if stage == "ambiguous" {
				kind = "rust"
			}
			owner.send(kind)
			require.Error(t, owner.cmd.Wait())
			require.Equal(t, map[string]int{"pending": 81, "spawned": 83, "registered": 84}[fault], owner.cmd.ProcessState.ExitCode())
		}
		peer.expect("acquire", "denied")
		token := query(`SELECT owner||'|'||epoch FROM eval_admission`)
		parts := strings.Split(token, "|")
		require.Len(t, parts, 2)
		where := ` WHERE owner='` + parts[0] + `' AND epoch=` + parts[1]
		recoverOwner := func() string {
			return query(`UPDATE eval_admission SET owner=NULL,backend=NULL` + where + ` AND NOT child_pending AND NOT EXISTS(SELECT FROM eval_ecs_claims) RETURNING epoch`)
		}
		if stage != "reserved" {
			require.Empty(t, recoverOwner())
		}
		registered := query(`SELECT coalesce(child_pid,0) FROM eval_admission`)
		if stage != "registered" {
			require.Equal(t, "0", registered)
		}
		var status unix.WaitStatus
		if fault == "spawned" || fault == "registered" {
			n, err := unix.Wait4(-group, &status, unix.WNOHANG, nil)
			require.NoError(t, err)
			require.Zero(t, n)
			entries, err := os.ReadDir("/proc")
			require.NoError(t, err)
			var members []int
			for _, entry := range entries {
				pid, err := strconv.Atoi(entry.Name())
				if err != nil {
					continue
				}
				if pg, err := unix.Getpgid(pid); err == nil && pg == group {
					members = append(members, pid)
				}
			}
			require.Len(t, members, 1)
			pid := members[0]
			fd, err := unix.PidfdOpen(pid, 0)
			require.NoError(t, err)
			defer unix.Close(fd)
			defer unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0)
			if stage == "registered" {
				require.Equal(t, strconv.Itoa(pid), registered)
			}
			t.Logf("stage=%s live pid=%d registered=%s", stage, pid, registered)
			switch stage {
			case "spawned":
				work("go", "unregistered", "independent", 5)
			case "registered":
				work("go", "registered", "independent", 4)
			case "ambiguous":
				work("ecs", "unknown-startup", "example", 7)
			}
			peer.expect("acquire", "denied")
			require.NoError(t, unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0))
			n, err = unix.Wait4(pid, &status, 0, nil)
			require.NoError(t, err)
			require.Equal(t, pid, n)
			require.True(t, status.Signaled())
			require.Equal(t, unix.SIGKILL, status.Signal())
		}
		_, err := unix.Wait4(-group, &status, unix.WNOHANG, nil)
		require.ErrorIs(t, err, unix.ECHILD)
		peer.expect("acquire", "denied")
		t.Logf("stage=%s group=%d confirmed empty epoch=%s", stage, group, parts[1])
		if stage != "reserved" {
			require.Equal(t, parts[1], query(`UPDATE eval_admission SET child_pending=false,child_pid=NULL`+where+` AND child_pending RETURNING epoch`))
		}
		peer.expect("acquire", "denied")
		if stage == "ambiguous" {
			const state = `SELECT target,owner,operation FROM eval_ecs_claims`
			claim := query(state)
			require.Contains(t, claim, "unknown-startup")
			require.Empty(t, recoverOwner())
			peer.expect("acquire", "denied")
			require.Equal(t, claim, query(state))
			break
		}
		require.Equal(t, parts[1], recoverOwner())
		peer.expect("acquire", "ok")
		if stage == "registered" {
			peer.send("rust")
			result := peer.read()
			require.Equal(t, "child="+query(`SELECT child_pid FROM eval_admission`), result)
			work("ecs", "restart", "independent", 2)
			peer.expect("stop", "ok")
		}
		peer.expect("release", "ok")
	}
	peer.join()
}
