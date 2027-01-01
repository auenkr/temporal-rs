package mysqlcontinue

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
)

// Only the mutable-state transaction takes a shard lock. Let Go commit the
// new-branch history transaction normally before pausing this transaction.
type gatedDB struct {
	sqlplugin.DB
	gate        int32
	loseAck     bool
	abortCommit bool
	abortDelete bool
}

type gatedTx struct {
	deleted bool
	sqlplugin.Tx
	shard       int32
	gate        int32
	loseAck     bool
	abortCommit bool
	abortDelete bool
}

func (db *gatedDB) BeginTx(ctx context.Context) (sqlplugin.Tx, error) {
	tx, err := db.DB.BeginTx(ctx)
	if err != nil {
		return nil, err
	}
	return &gatedTx{Tx: tx, gate: db.gate, loseAck: db.loseAck, abortCommit: db.abortCommit, abortDelete: db.abortDelete}, nil
}

func (tx *gatedTx) ReadLockShards(ctx context.Context, f sqlplugin.ShardsFilter) (int64, error) {
	tx.shard = f.ShardID
	if tx.gate != 0 {
		tx.shard = tx.gate
	}
	return tx.Tx.ReadLockShards(ctx, f)
}

func (tx *gatedTx) Commit() error {
	if tx.deleted && tx.loseAck {
		if err := tx.Tx.Commit(); err != nil {
			return err
		}
		return fmt.Errorf("lost execution delete reply")
	}
	if tx.shard != 0 && tx.abortCommit {
		if err := tx.Rollback(); err != nil {
			return err
		}
		return fmt.Errorf("injected mutable state commit failure")
	}
	if tx.shard != 0 && tx.loseAck {
		if err := tx.Tx.Commit(); err != nil {
			return err
		}
		return fmt.Errorf("lost Continue-As-New reply")
	}
	if tx.shard != 0 {
		if err := os.WriteFile(marker(tx.shard, "ready"), nil, 0600); err != nil {
			_ = tx.Rollback()
			return err
		}
		deadline := time.Now().Add(45 * time.Second)
		for {
			if _, err := os.Stat(marker(tx.shard, "release")); err == nil {
				break
			}
			if time.Now().After(deadline) {
				_ = tx.Rollback()
				return fmt.Errorf("commit gate timeout on %d", tx.shard)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	return tx.Tx.Commit()
}

func marker(shard int32, phase string) string {
	return filepath.Join(os.Getenv("CONTINUE_GATE"), fmt.Sprintf("%d.%s", shard, phase))
}

func awaitFile(t *testing.T, shard int32, phase string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := os.Stat(marker(shard, phase))
		return err == nil
	}, 30*time.Second, 20*time.Millisecond, "shard %d %s", shard, phase)
}

func deadlockCount(t *testing.T, db *sql.DB) int {
	var status string
	var count int
	require.NoError(t, db.QueryRow("SELECT STATUS, COUNT FROM information_schema.INNODB_METRICS WHERE NAME='lock_deadlocks'").Scan(&status, &count))
	require.Equal(t, "enabled", status)
	return count
}

func overlap(t *testing.T, db *sql.DB, shard int32, serverBlock, guarded bool) {
	t.Helper()
	awaitFile(t, shard, "ready")
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	signal := func(phase string) {
		require.NoError(t, os.WriteFile(marker(shard, phase), nil, 0600))
	}
	wait := func(query string, args ...any) {
		require.Eventually(t, func() bool {
			var n int
			err := db.QueryRowContext(ctx, query, args...).Scan(&n)
			if err != nil {
				t.Log(err)
			}
			return err == nil && n > 0
		}, 12*time.Second, 25*time.Millisecond, "no observed wait for %s", query)
	}
	owner, err := db.Conn(ctx)
	require.NoError(t, err)
	defer owner.Close()
	var ownerID int64
	require.NoError(t, owner.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&ownerID))
	var lock *sql.Conn
	if serverBlock {
		// Disposable Actions MySQL only. Hold COMMIT inside the server.
		lock, err = db.Conn(ctx)
		require.NoError(t, err)
		defer lock.Close()
		_, err = lock.ExecContext(ctx, "FLUSH TABLES WITH READ LOCK")
		require.NoError(t, err)
		defer lock.ExecContext(context.Background(), "UNLOCK TABLES")
		signal("release")
		wait("SELECT COUNT(*) FROM performance_schema.metadata_locks WHERE OBJECT_TYPE='COMMIT' AND LOCK_STATUS='PENDING'")
	}
	tx, err := owner.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	done := make(chan error, 1)
	go func() {
		result, err := tx.ExecContext(ctx, "UPDATE shards SET range_id=11 WHERE shard_id=? AND range_id=10", shard)
		if err == nil {
			var n int64
			n, err = result.RowsAffected()
			if err == nil && n != 1 {
				err = fmt.Errorf("takeover affected %d rows", n)
			}
		}
		done <- err
	}()
	if serverBlock {
		wait("SELECT COUNT(*) FROM performance_schema.metadata_locks l JOIN performance_schema.threads t ON t.THREAD_ID=l.OWNER_THREAD_ID WHERE t.PROCESSLIST_ID=? AND l.LOCK_STATUS='PENDING' AND l.OBJECT_TYPE='GLOBAL'", ownerID)
	} else {
		wait("SELECT COUNT(*) FROM performance_schema.data_lock_waits w JOIN performance_schema.threads t ON t.THREAD_ID=w.REQUESTING_THREAD_ID JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.BLOCKING_ENGINE_LOCK_ID WHERE t.PROCESSLIST_ID=? AND l.OBJECT_NAME='shards' AND l.LOCK_TYPE='RECORD'", ownerID)
	}
	// A third connection sees only committed data while takeover is waiting.
	const view = "SELECT (SELECT COUNT(*) FROM executions WHERE shard_id=?), (SELECT COUNT(*) FROM history_node WHERE shard_id=?), (SELECT COUNT(*) FROM history_tree WHERE shard_id=?), HEX(run_id) FROM current_executions WHERE shard_id=?"
	check := func(row *sql.Row, executions, nodes, trees, run int) {
		var e, n, b int
		var id string
		require.NoError(t, row.Scan(&e, &n, &b, &id))
		require.Equal(t, []int{executions, nodes, trees}, []int{e, n, b})
		require.Equal(t, fmt.Sprintf("%032X", run), id)
	}
	args := []any{shard, shard, shard, shard}
	if guarded {
		check(db.QueryRowContext(ctx, view, args...), 1, 0, 0, 2)
	} else {
		check(db.QueryRowContext(ctx, view, args...), 1, 2, 1, 2)
	}
	if serverBlock {
		_, err = lock.ExecContext(ctx, "UNLOCK TABLES")
		require.NoError(t, err)
	} else {
		signal("release")
	}
	require.NoError(t, <-done)
	// The new owner must see the complete publication before releasing its lock.
	check(tx.QueryRowContext(ctx, view, args...), 2, 2, 1, 3)
	require.NoError(t, tx.Commit())
	signal("taken")
	t.Logf("shard=%d serverBlocked=%t guarded=%t takeover waited and observed both histories and successor", shard, serverBlock, guarded)
}

// Fail after the last DELETE has executed, before txExecute can commit.
func (tx *gatedTx) DeleteFromExecutions(ctx context.Context, filter sqlplugin.ExecutionsFilter) (sql.Result, error) {
	result, err := tx.Tx.DeleteFromExecutions(ctx, filter)
	tx.deleted = err == nil
	if err == nil && tx.abortDelete {
		return nil, fmt.Errorf("interrupted after execution delete")
	}
	return result, err
}
