package fixture

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/persistence"
	store "go.temporal.io/server/common/persistence/sql"
)

// Single disposable DLQ. Only coordinated drains can advance this generation.
// Pinned Go reads use another connection while the generation row stays locked.
func checkGenerations(t *testing.T, db *sql.DB, q persistence.Queue, goWrite func(string, int64), rust func(string), open func() (*store.Factory, persistence.Queue)) {
	t.Helper()
	ctx := context.Background()
	_, err := db.Exec(`CREATE TABLE fixture_generation(epoch bigint NOT NULL);
		INSERT INTO fixture_generation VALUES(1);
		CREATE TABLE fixture_refs(handle bytea PRIMARY KEY DEFAULT uuid_send(gen_random_uuid()),
			epoch bigint NOT NULL, kind text NOT NULL, cursor_bytes bytea, purge_end bigint)`)
	require.NoError(t, err)
	lock := func() (*sql.Tx, int64) {
		tx, err := db.Begin()
		require.NoError(t, err)
		var epoch int64
		require.NoError(t, tx.QueryRow("SELECT epoch FROM fixture_generation FOR UPDATE").Scan(&epoch))
		return tx, epoch
	}
	issue := func() (cursor, bound, raw []byte) {
		tx, epoch := lock()
		defer tx.Rollback()
		page, raw, err := q.ReadMessagesFromDLQ(ctx, -1, 2, 1, nil)
		require.NoError(t, err)
		require.Len(t, page, 1)
		require.Zero(t, page[0].ID)
		require.Len(t, raw, 8)
		listed, _, err := q.ReadMessagesFromDLQ(ctx, -1, 2, 10, nil)
		require.NoError(t, err)
		require.Len(t, listed, 3)
		require.Equal(t, int64(1), listed[1].ID)
		require.NoError(t, tx.QueryRow("INSERT INTO fixture_refs(epoch,kind,cursor_bytes) VALUES($1,'page',$2) RETURNING handle", epoch, raw).Scan(&cursor))
		require.NoError(t, tx.QueryRow("INSERT INTO fixture_refs(epoch,kind,purge_end) VALUES($1,'purge',$2) RETURNING handle", epoch, listed[1].ID).Scan(&bound))
		require.NoError(t, tx.Commit())
		return cursor, bound, raw
	}
	invalid := errors.New("unknown or wrong-purpose reference")
	stale := errors.New("stale generation")
	use := func(kind string, handle []byte, commit bool) ([]string, error) {
		tx, epoch := lock()
		defer tx.Rollback()
		var issued int64
		var raw []byte
		var end sql.NullInt64
		err := tx.QueryRow("SELECT epoch,cursor_bytes,purge_end FROM fixture_refs WHERE handle=$1 AND kind=$2", handle, kind).Scan(&issued, &raw, &end)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, invalid
		}
		require.NoError(t, err)
		if issued != epoch {
			return nil, stale
		}
		if kind == "page" {
			rows, _, err := q.ReadMessagesFromDLQ(ctx, -1, 2, 10, raw)
			require.NoError(t, err)
			var labels []string
			for _, row := range rows {
				labels = append(labels, string(row.Data))
			}
			return labels, nil
		}
		require.True(t, end.Valid && end.Int64 == 1)
		res, err := tx.Exec("DELETE FROM queue WHERE queue_type=-1 AND message_id BETWEEN 0 AND $1", end.Int64)
		require.NoError(t, err)
		count, err := res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(2), count)
		_, err = tx.Exec("UPDATE fixture_generation SET epoch=epoch+1")
		require.NoError(t, err)
		if commit {
			return nil, tx.Commit()
		}
		return nil, tx.Rollback()
	}
	fill := func(prefix string) {
		goWrite(prefix+"0", 0)
		rust(prefix + "1")
		goWrite(prefix+"2", 2)
	}
	fill("old")
	oldPage, oldBound, oldRaw := issue()
	_, err = use("purge", oldBound, false)
	require.NoError(t, err)
	labels, err := use("page", oldPage, false)
	require.NoError(t, err)
	require.Equal(t, []string{"old1", "old2"}, labels)

	tx, epoch := lock()
	defer tx.Rollback()
	require.Equal(t, int64(1), epoch)
	_, err = tx.Exec("DELETE FROM queue WHERE queue_type=-1; UPDATE fixture_generation SET epoch=epoch+1")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	fill("new")
	reopened, reader := open()
	defer reopened.Close()
	q = reader
	newPage, newBound, newRaw := issue()
	require.Equal(t, oldRaw, newRaw)
	require.NotEqual(t, oldPage, newPage)
	require.NotEqual(t, oldBound, newBound)
	for _, test := range []struct {
		kind   string
		handle []byte
		want   error
	}{
		{"page", oldPage, stale}, {"purge", oldBound, stale},
		{"page", oldRaw, invalid}, {"purge", []byte("1"), invalid},
		{"page", newBound, invalid}, {"purge", newPage, invalid},
	} {
		_, err := use(test.kind, test.handle, true)
		require.ErrorIs(t, err, test.want)
	}
	checkRows := func(want ...string) {
		rows, _, err := q.ReadMessagesFromDLQ(ctx, -1, 2, 10, nil)
		require.NoError(t, err)
		var got []string
		for _, row := range rows {
			got = append(got, string(row.Data))
		}
		require.Equal(t, want, got)
	}
	checkRows("new0", "new1", "new2")
	labels, err = use("page", newPage, false)
	require.NoError(t, err)
	require.Equal(t, []string{"new1", "new2"}, labels)
	_, _, err = q.ReadMessagesFromDLQ(ctx, -1, 2, 10, newPage)
	require.ErrorContains(t, err, "invalid next page token")
	_, err = use("purge", newBound, true)
	require.NoError(t, err)
	checkRows("new2")
	_, err = use("page", newPage, false)
	require.ErrorIs(t, err, stale)
	_, err = use("purge", newBound, true)
	require.ErrorIs(t, err, stale)

	// Negative control: a legacy owner bypasses the generation lock.
	require.NoError(t, q.RangeDeleteMessagesFromDLQ(ctx, -1, 2))
	fill("rollback")
	bypassPage, bypassBound, _ := issue()
	require.NoError(t, q.RangeDeleteMessagesFromDLQ(ctx, -1, 2))
	fill("untracked")
	labels, err = use("page", bypassPage, false)
	require.NoError(t, err)
	require.Equal(t, []string{"untracked1", "untracked2"}, labels)
	_, err = use("purge", bypassBound, false)
	require.NoError(t, err)
	checkRows("untracked0", "untracked1", "untracked2")
	rows, _, err := q.ReadMessagesFromDLQ(ctx, -1, 2, 10, oldRaw)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, "untracked1", string(rows[0].Data))
	require.Equal(t, "untracked2", string(rows[1].Data))
	require.NoError(t, q.RangeDeleteMessagesFromDLQ(ctx, -1, 1))
	checkRows("untracked2")
	t.Log("generation guard rejected stale, raw and cross-purpose handles; legacy cursor skipped 0 and old bound removed 0,1")
}
