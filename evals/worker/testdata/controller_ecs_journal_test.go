package ecsprobe

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func journalUpgrade(t *testing.T, ctx context.Context, addr string, env []string, query func(string) string, work func(string, string, string, int)) {
	legacyAdmissionTable(query)
	const current = "supervise_cutover"
	const admission = `SELECT row_to_json(a)::text FROM eval_admission a`
	const claims = `SELECT target,owner,operation FROM eval_ecs_claims ORDER BY target`
	const receipts = `SELECT epoch,owner FROM eval_releases ORDER BY epoch`
	legacy := func() *supervisor { return supervisorVersion(t, ctx, addr, "legacy::supervise_cutover", env...) }
	old := legacy()
	old.expect("acquire", "ok")
	before := query(admission)
	barrier, err := pgx.Connect(ctx, "postgres://postgres@"+addr+"/postgres?sslmode=disable")
	require.NoError(t, err)
	defer barrier.Close(ctx)
	lock := func(key int) {
		_, err := barrier.Exec(ctx, "SELECT pg_advisory_lock(127129,$1)", key)
		require.NoError(t, err)
	}
	unlock := func(key int) {
		var ok bool
		require.NoError(t, barrier.QueryRow(ctx, "SELECT pg_advisory_unlock(127129,$1)", key).Scan(&ok))
		require.True(t, ok)
	}
	wait := func(key, count int) {
		deadline := time.Now().Add(2 * time.Second)
		for {
			var waiting int
			require.NoError(t, barrier.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=127129 AND objid::int=$1 AND NOT granted`, key).Scan(&waiting))
			if waiting == count {
				return
			}
			require.True(t, time.Now().Before(deadline))
			time.Sleep(10 * time.Millisecond)
		}
	}
	lock(2)
	interrupted := beginSupervisor(t, ctx, addr, current, "INIT_BARRIER=1")
	wait(2, 1)
	require.Equal(t, "t", query(`SELECT to_regclass('eval_releases') IS NULL`))
	// Terminate the blocked backend. A disconnected client alone need not
	// stop PostgreSQL from finishing an already submitted statement.
	require.Equal(t, "t", query(`SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND classid=127129 AND objid=2 AND NOT granted`))
	require.Error(t, interrupted.cmd.Wait())
	wait(2, 0)
	unlock(2)
	lock(1)
	require.Equal(t, "t", query(`SELECT to_regclass('eval_releases') IS NULL`))
	require.Equal(t, before, query(admission))
	t.Log("precommit interruption rolled back journal creation")
	a := beginSupervisor(t, ctx, addr, current)
	b := beginSupervisor(t, ctx, addr, current)
	wait(1, 2)
	unlock(1)
	for _, s := range []*supervisor{a, b} {
		require.Equal(t, "online", s.read())
		s.expect("acquire", "denied")
	}
	require.Equal(t, before, query(admission))
	require.Empty(t, query(receipts))
	require.Empty(t, query(claims))
	t.Log("two queued initializers online, old ownership unchanged, no historical receipts")
	old.expect("release", "ok")
	old.join()
	a.expect("acquire", "ok")
	b.expect("acquire", "denied")
	receipt := query(`SELECT epoch,owner FROM eval_admission`)
	a.expect("release", "ok")
	a.join()
	b.join()
	require.Equal(t, receipt, query(receipts))
	// A real receipt predates a later legacy unresolved dispatch. Keep both
	// intact while the fixture applies and reverses each schema mutation.
	old = legacy()
	old.expect("acquire", "ok")
	old.send("rust")
	result := old.read()
	require.Equal(t, "child="+query(`SELECT child_pid FROM eval_admission`), result)
	work("ecs", "legacy-unknown", "example", 7)
	old.expect("stop", "ok")
	old.expect("release", "denied")
	old.join()
	before = query(admission)
	claim := query(claims)
	require.Contains(t, claim, "legacy-unknown")
	unchanged := func() {
		require.Equal(t, before, query(admission))
		require.Equal(t, claim, query(claims))
		require.Equal(t, receipt, query(receipts))
	}
	for _, tc := range []struct{ name, alter, restore string }{
		{"unlogged", "SET UNLOGGED", "SET LOGGED"},
		{"nullable owner", "ALTER COLUMN owner DROP NOT NULL", "ALTER COLUMN owner SET NOT NULL"},
		{"missing key", "DROP CONSTRAINT eval_releases_pkey", "ADD PRIMARY KEY(epoch)"},
		{"wrong epoch type", "ALTER COLUMN epoch TYPE integer", "ALTER COLUMN epoch TYPE bigint"},
	} {
		query("ALTER TABLE eval_releases " + tc.alter)
		unchanged()
		bad := beginSupervisor(t, ctx, addr, current)
		require.Equal(t, "incompatible", bad.read())
		bad.join()
		unchanged()
		query("ALTER TABLE eval_releases " + tc.restore)
		unchanged()
		t.Logf("rejected %s with admission, claim and receipt unchanged", tc.name)
	}
	retry := newSupervisor(t, ctx, addr)
	retry.expect("acquire", "denied")
	retry.join()
	unchanged()
}
