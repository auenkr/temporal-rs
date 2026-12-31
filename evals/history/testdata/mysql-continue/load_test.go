package mysqlcontinue

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	p "go.temporal.io/server/common/persistence"
)

func loadTest(t *testing.T, db *sql.DB, store p.ExecutionStore,
	seed func(int32, int64, int64) *p.InternalUpdateWorkflowExecutionRequest,
	gated func(int32) p.ExecutionStore,
) {
	const goShard = 53
	_, err := db.Exec("INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (53, 10, X'00', 'Proto3')")
	require.NoError(t, err)
	deadlocks := deadlockCount(t, db)
	for round := int32(0); round < 6; round++ {
		for _, shard := range []int32{51, 52, goShard} {
			base := shard*100 + round*10
			signal := func(lane int32, phase string) {
				require.NoError(t, os.WriteFile(marker(base+lane, phase), nil, 0600))
			}
			owner := int64(10 + round)
			var requests [4]*p.InternalUpdateWorkflowExecutionRequest
			results := make(chan error, 2)
			start := func(s p.ExecutionStore, req *p.InternalUpdateWorkflowExecutionRequest) {
				go func() { results <- s.UpdateWorkflowExecution(t.Context(), req) }()
			}
			if shard == goShard {
				for i := range requests {
					req := seed(shard, owner, int64(4*round)+int64(i)+1)
					req.UpdateWorkflowMutation.DBRecordVersion = 2
					requests[i] = req
				}
				for i := range 2 {
					start(gated(base+int32(i)), requests[i])
				}
			}
			for lane := range int32(4) {
				if shard != goShard || lane < 2 {
					awaitFile(t, base+lane, "ready")
				}
			}
			takeRange(t, db, shard, owner, func() {
				checkLoad(t, db, shard, round, 0)
				signal(0, "release")
				signal(1, "release")
			})
			if shard == goShard {
				for range 2 {
					require.NoError(t, <-results)
				}
				for _, req := range requests[2:] {
					start(store, req)
				}
				for range 2 {
					require.ErrorAs(t, <-results, new(*p.ShardOwnershipLostError))
				}
			} else {
				for lane := int32(2); lane < 4; lane++ {
					signal(lane, "taken")
				}
				for lane := int32(2); lane < 4; lane++ {
					awaitFile(t, base+lane, "stale")
				}
			}
			checkLoad(t, db, shard, round, 2)
			if shard == goShard {
				for _, req := range requests[2:] {
					req.RangeID++
					start(store, req)
				}
				for range 2 {
					require.NoError(t, <-results)
				}
			} else {
				signal(2, "retry")
				signal(3, "retry")
				for lane := range int32(4) {
					awaitFile(t, base+lane, "done")
				}
			}
			checkLoad(t, db, shard, round, 4)
			if shard == 51 {
				for lane := range int32(4) {
					signal(lane, "next")
				}
			}
		}
		// Rust waits on shard 52 until both comparisons have read this round.
		compare(t, db, goShard, 51, false)
		compare(t, db, goShard, 52, false)
		require.Equal(t, deadlocks, deadlockCount(t, db))
		t.Logf("range=%d each store committed 2 writers, rejected 2 stale writes, recovered 2 retries, zero deadlocks", 11+round)
		for lane := range int32(4) {
			require.NoError(t, os.WriteFile(marker(5200+10*round+lane, "next"), nil, 0600))
		}
	}
}

// Observe a waiting takeover and two distinct holders on the same shard row.
func takeRange(t *testing.T, db *sql.DB, shard int32, owner int64, release func()) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	var id int64
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id))
	done := make(chan error, 1)
	go func() {
		_, err := conn.ExecContext(ctx, "UPDATE shards SET range_id=range_id+1 WHERE shard_id=? AND range_id=?", shard, owner)
		done <- err
	}()
	require.Eventually(t, func() bool {
		var holders int
		err := db.QueryRowContext(ctx, `SELECT COUNT(DISTINCT holder.THREAD_ID)
			FROM performance_schema.data_lock_waits w
			JOIN performance_schema.threads t ON t.THREAD_ID=w.REQUESTING_THREAD_ID
			JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.BLOCKING_ENGINE_LOCK_ID
			JOIN performance_schema.data_locks holder ON holder.OBJECT_SCHEMA=l.OBJECT_SCHEMA
				AND holder.OBJECT_NAME=l.OBJECT_NAME AND holder.INDEX_NAME=l.INDEX_NAME
				AND holder.LOCK_DATA=l.LOCK_DATA AND holder.LOCK_TYPE='RECORD'
				AND holder.LOCK_STATUS='GRANTED' AND holder.LOCK_MODE LIKE 'S%'
			WHERE t.PROCESSLIST_ID=? AND l.OBJECT_NAME='shards' AND l.LOCK_TYPE='RECORD'`, id).Scan(&holders)
		return err == nil && holders == 2
	}, 10*time.Second, 25*time.Millisecond, "shard %d takeover did not wait on two writers", shard)
	release()
	require.NoError(t, <-done)
	var actual int64
	require.NoError(t, db.QueryRow("SELECT range_id FROM shards WHERE shard_id=?", shard).Scan(&actual))
	require.Equal(t, owner+1, actual)
}

// Each fixture uses run IDs 100*index+2 and 100*index+3. Check every
// pointer, including earlier rounds, independently of the byte comparison.
func checkLoad(t *testing.T, db *sql.DB, shard, round, committed int32) {
	t.Helper()
	prior := 4 * round
	var executions, pointers, nodes, trees int32
	err := db.QueryRow(`SELECT
		(SELECT COUNT(*) FROM executions WHERE shard_id=?),
		(SELECT COUNT(*) FROM current_executions WHERE shard_id=? AND
			CAST(CONV(HEX(run_id),16,10) AS UNSIGNED) =
			100*CAST(SUBSTRING_INDEX(workflow_id,'-',-1) AS UNSIGNED)+2+
			(CAST(SUBSTRING_INDEX(workflow_id,'-',-1) AS UNSIGNED)<=?)),
		(SELECT COUNT(*) FROM history_node WHERE shard_id=?),
		(SELECT COUNT(*) FROM history_tree WHERE shard_id=?)`,
		shard, shard, prior+committed, shard, shard).Scan(&executions, &pointers, &nodes, &trees)
	require.NoError(t, err)
	visible := prior + committed
	if shard != 52 && committed < 4 {
		visible += 2 // ordinary appends precede the range check and commit
	}
	require.Equal(t, []int32{prior*2 + 4 + committed, prior + 4, visible * 2, visible},
		[]int32{executions, pointers, nodes, trees}, "shard=%d round=%d committed=%d", shard, round, committed)
}
