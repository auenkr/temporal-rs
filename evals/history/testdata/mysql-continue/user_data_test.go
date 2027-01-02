package mysqlcontinue

import (
	"bytes"
	"database/sql"
	"math"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	storeSQL "go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/resolver"
)

func userDataBoundary(t *testing.T, db *sql.DB, cfg config.SQL) {
	const ns = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	ctx := t.Context()
	factory := storeSQL.NewFactory(cfg, resolver.NewNoopResolver(), "test", log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
	store, err := factory.NewTaskStore()
	require.NoError(t, err)
	defer store.Close()
	update := func(version int64, b byte, add, remove string) *p.InternalSingleTaskQueueUserDataUpdate {
		u := &p.InternalSingleTaskQueueUserDataUpdate{
			Version: version, UserData: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{b}},
			BuildIdsAdded: []string{add}, Applied: new(bool), Conflicting: new(bool),
		}
		if remove != "" {
			u.BuildIdsRemoved = []string{remove}
		}
		return u
	}
	seed := &p.InternalUpdateTaskQueueUserDataRequest{NamespaceID: ns, Updates: map[string]*p.InternalSingleTaskQueueUserDataUpdate{}}
	for _, name := range []string{"a-go", "z-go", "a-rust", "z-rust"} {
		seed.Updates[name] = update(0, 1, "old", "")
	}
	require.NoError(t, store.UpdateTaskQueueUserData(ctx, seed))
	for step, version := range []int64{math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MinInt64} {
		if step == 1 {
			query := "UPDATE task_queue_user_data SET version=9223372036854775807 WHERE namespace_id=? AND task_queue_name IN ('z-go','z-rust')"
			if cfg.PluginName == sqlplugin.PluginNamePostgreSQL {
				query = "UPDATE task_queue_user_data SET version=9223372036854775807 WHERE namespace_id=$1 AND task_queue_name IN ('z-go','z-rust')"
			}
			result, err := db.ExecContext(ctx, query, bytes.Repeat([]byte{0xaa}, 16))
			require.NoError(t, err)
			n, err := result.RowsAffected()
			require.NoError(t, err)
			require.EqualValues(t, 2, n)
		}
		req := &p.InternalUpdateTaskQueueUserDataRequest{NamespaceID: ns, Updates: map[string]*p.InternalSingleTaskQueueUserDataUpdate{
			"z-go": update(version, 2, "new", "old"),
		}}
		if step < 2 {
			req.Updates["a-go"] = update(1, 2, "new", "old")
		}
		if step == 3 {
			req.Updates["z-go"] = update(version, 3, "final", "new")
		}
		err := store.UpdateTaskQueueUserData(ctx, req)
		conflict := step == 0 || step == 2
		if conflict {
			require.ErrorAs(t, err, new(*p.ConditionFailedError))
		} else {
			require.NoError(t, err)
		}
		for name, u := range req.Updates {
			require.Equal(t, !conflict, *u.Applied)
			require.Equal(t, conflict && name == "z-go", *u.Conflicting)
		}
		gate := int32(241 + step)
		require.NoError(t, os.WriteFile(marker(gate, "start"), nil, 0600))
		awaitFile(t, gate, "done")
		expected := map[string][]string{"old": {}, "new": {}, "final": {}}
		for _, prefix := range []string{"a-", "z-"} {
			v, b, build := int64(1), byte(1), "old"
			if step > 0 {
				v, b, build = 2, 2, "new"
				if prefix == "z-" {
					v = math.MinInt64
					if step == 3 {
						v, b, build = math.MinInt64+1, 3, "final"
					}
				}
			}
			for _, impl := range []string{"go", "rust"} {
				name := prefix + impl
				row, err := store.GetTaskQueueUserData(ctx, &p.GetTaskQueueUserDataRequest{NamespaceID: ns, TaskQueue: name})
				require.NoError(t, err)
				require.Equal(t, v, row.Version)
				require.Equal(t, []byte{b}, row.UserData.Data)
				expected[build] = append(expected[build], name)
			}
		}
		for build, names := range expected {
			got, err := store.GetTaskQueuesByBuildId(ctx, &p.GetTaskQueuesByBuildIdRequest{NamespaceID: ns, BuildID: build})
			require.NoError(t, err)
			require.ElementsMatch(t, names, got)
		}
		t.Logf("verified Go/Rust user data and build mappings step=%d conflict=%v", step, conflict)
	}
}
