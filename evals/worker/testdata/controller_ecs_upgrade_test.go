package ecsprobe

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func upgradeSupervisor(t *testing.T, ctx context.Context, addr string, env []string, query func(string) string, mode string, work func(string, string, string, int)) {
	legacyAdmissionTable(query)
	legacy := func() *supervisor { return supervisorVersion(t, ctx, addr, "legacy::supervise_cutover", env...) }
	launch := func(s *supervisor) {
		s.send("rust")
		result := s.read()
		require.Equal(t, "child="+query(`SELECT child_pid FROM eval_admission`), result)
	}
	const state = `SELECT row_to_json(a)::text FROM eval_admission a`
	const claims = `SELECT target,owner,operation FROM eval_ecs_claims ORDER BY target`
	const receipts = `SELECT epoch,owner FROM eval_releases ORDER BY epoch`
	old := legacy()
	old.expect("acquire", "ok")
	launch(old)
	if mode == "upgrade-ambiguous" {
		work("ecs", "legacy-unknown", "example", 7)
		old.expect("stop", "ok")
		old.expect("release", "denied")
		old.join()
	} else {
		work("ecs", "legacy-first", "independent", 6)
		if mode == "upgrade-released" {
			old.expect("stop", "ok")
		}
	}
	token := strings.Split(query(`SELECT owner||'|'||epoch FROM eval_admission`), "|")
	require.Len(t, token, 2)
	if mode == "upgrade-released" {
		old.expect("release", "ok")
		old.join()
	}
	require.Equal(t, "t", query(`SELECT to_regclass('eval_releases') IS NULL`))
	before, claim := query(state), query(claims)
	recovery := func() *supervisor {
		return newSupervisor(t, ctx, addr, "RECOVER_OWNER="+token[0], "RECOVER_EPOCH="+token[1])
	}
	for i := 0; i < 2; i++ {
		probe := recovery()
		probe.expect("recover", "denied")
		if mode != "upgrade-released" {
			probe.expect("acquire", "denied")
		}
		probe.join()
		require.Equal(t, before, query(state))
		require.Equal(t, claim, query(claims))
		require.Empty(t, query(receipts))
	}
	t.Logf("%s two initializations preserved admission=%s claim=%s receipts=0", mode, before, claim)
	if mode == "upgrade-ambiguous" {
		require.Contains(t, claim, "legacy-unknown")
		return
	}
	if mode == "upgrade-active" {
		old.expect("check", "ok")
		old.expect("stop", "ok")
		old.expect("release", "ok")
		old.join()
	}
	require.Empty(t, query(receipts))
	probe := recovery()
	probe.expect("recover", "denied")
	probe.join()
	run := func(s *supervisor, id string, size int) string {
		s.expect("acquire", "ok")
		launch(s)
		work("ecs", id, "independent", size)
		row := query(`SELECT epoch,owner FROM eval_admission`)
		s.expect("stop", "ok")
		s.expect("release", "ok")
		s.join()
		return row
	}
	second := run(newSupervisor(t, ctx, addr, env...), "new-first", 5)
	require.Equal(t, second, query(receipts))
	third := run(legacy(), "rollback", 4)
	require.Equal(t, second, query(receipts))
	require.True(t, strings.HasPrefix(third, "3|"))
	fourth := run(newSupervisor(t, ctx, addr, env...), "re-upgrade", 3)
	require.Equal(t, second+"\n"+fourth, query(receipts))
	require.Equal(t, "2,4", query(`SELECT string_agg(epoch::text,',' ORDER BY epoch) FROM eval_releases`))
	require.Empty(t, query(claims))
	require.Equal(t, "4", query(`SELECT epoch FROM eval_admission WHERE owner IS NULL AND NOT child_pending`))
	t.Log("old/new/old/new complete receipts=2,4")
}
