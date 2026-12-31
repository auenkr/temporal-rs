package mysqlcontinue

import (
	"database/sql"
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	p "go.temporal.io/server/common/persistence"
)

// Pinned SQL has no cursor to hand off. Check both entry points before
// assuming a missing page means that the shard has been fully scanned.
func listConcrete(t *testing.T, db *sql.DB, store p.ExecutionStore, manager p.ExecutionManager) {
	ctx := t.Context()
	_, err := db.ExecContext(ctx, "INSERT INTO shards (shard_id, range_id, data, data_encoding) VALUES (230, 10, 'x', 'Proto3')")
	require.NoError(t, err)
	// Shard 220 retains B and C from the delayed delete case.
	for i, shard := range []int32{230, 220} {
		before := readRows(t, db, "executions", shard)
		require.Len(t, before, 2*i)
		for j, page := range []p.ListConcreteExecutionsRequest{
			{PageSize: 100}, {PageSize: 1}, {PageSize: 1, PageToken: []byte{0, 255, 1}},
			{PageSize: 0, PageToken: []byte(`{"offset":1}`)}, {PageSize: -1},
		} {
			page.ShardID = shard
			response, err := store.ListConcreteExecutions(ctx, &page)
			require.Nil(t, response)
			require.ErrorAs(t, err, new(*serviceerror.Unimplemented))
			managed, managedErr := manager.ListConcreteExecutions(ctx, &page)
			require.Nil(t, managed)
			require.ErrorAs(t, managedErr, new(*serviceerror.Unimplemented))
			require.EqualError(t, managedErr, err.Error())
			gate := int32(230 + 5*i + j)
			input, err := json.Marshal([]any{shard, page.PageSize, page.PageToken})
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(marker(gate, "input"), input, 0600))
			require.NoError(t, os.WriteFile(marker(gate, "start"), nil, 0600))
			awaitFile(t, gate, "done")
			actual, err := os.ReadFile(marker(gate, "json"))
			require.NoError(t, err)
			want, err := json.Marshal([]string{"serviceerror.Unimplemented", managedErr.Error()})
			require.NoError(t, err)
			require.JSONEq(t, string(want), string(actual))
			t.Logf("list shard=%d size=%d tokenBytes=%d both stores and managers matched %s", shard, page.PageSize, len(page.PageToken), want)
		}
		require.Equal(t, before, readRows(t, db, "executions", shard))
	}
}
