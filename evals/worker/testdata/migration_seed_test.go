package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	clockpb "go.temporal.io/server/api/clock/v1"
	enumspb "go.temporal.io/server/api/enums/v1"
	persist "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/proto"
)

const seedMethod = "ShardedSeedReplicationQueueWithUserDataEntries"

func migrationSeedInput(q, ns string) migration.TaskQueueUserDataReplicationParamsWithNamespace {
	p := migration.TaskQueueUserDataReplicationParamsWithNamespace{Namespace: ns}
	if q == primitives.MigrationShardedActivityTQ {
		p.PageSize, p.RPS = 2, 5
	}
	return p
}

// Every successful dispatch must append the three exact protobufs, and no
// other namespace's rows. Invalid dispatches must leave the queue untouched.
func checkMigrationSeed(t *testing.T, ctx context.Context, db *pgx.Conn, ns, id string, rust bool, probe func(string, string, string)) {
	t.Helper()
	nsID := uuid.MustParse(id)
	names := []string{"migration-seed-a", "migration-seed-b", "migration-seed-c"}
	var expected []*persist.TaskQueueUserData
	for i, name := range append(names, "migration-seed-foreign") {
		data := &persist.TaskQueueUserData{Clock: &clockpb.HybridLogicalClock{WallClock: 100 + int64(i), Version: int32(i + 1), ClusterId: 1}}
		raw, err := proto.Marshal(data)
		require.NoError(t, err)
		key := nsID
		if i == len(names) {
			key = uuid.New()
		} else {
			expected = append(expected, data)
		}
		_, err = db.Exec(ctx, "INSERT INTO task_queue_user_data(namespace_id,task_queue_name,data,data_encoding,version) VALUES ($1,$2,$3,'Proto3',1)", key[:], name, raw)
		require.NoError(t, err)
	}
	var last int64
	require.NoError(t, db.QueryRow(ctx, "SELECT coalesce(max(message_id),-1) FROM queue WHERE queue_type=$1", int32(persistence.NamespaceReplicationQueueType)).Scan(&last))
	check := func(want int) {
		t.Helper()
		rows, err := db.Query(ctx, "SELECT message_id,message_payload FROM queue WHERE queue_type=$1 AND message_id>$2 ORDER BY message_id", int32(persistence.NamespaceReplicationQueueType), last)
		require.NoError(t, err)
		defer rows.Close()
		n := 0
		for rows.Next() {
			require.Less(t, n, want)
			var raw []byte
			require.NoError(t, rows.Scan(&last, &raw))
			var task replication.ReplicationTask
			require.NoError(t, proto.Unmarshal(raw, &task))
			require.Equal(t, enumspb.REPLICATION_TASK_TYPE_TASK_QUEUE_USER_DATA, task.TaskType)
			require.NotNil(t, task.VisibilityTime)
			a := task.GetTaskQueueUserDataAttributes()
			require.NotNil(t, a)
			require.Equal(t, id, a.NamespaceId)
			require.Equal(t, names[n], a.TaskQueueName)
			require.True(t, proto.Equal(expected[n], a.UserData))
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("seed-%d.pb", last)), raw, 0600))
			n++
		}
		require.NoError(t, rows.Err())
		require.Equal(t, want, n)
	}
	for _, q := range []string{primitives.DefaultWorkerTaskQueue, primitives.MigrationShardedActivityTQ} {
		probe(q, seedMethod, "")
		check(0)
		if rust {
			probe(q, seedMethod, "temporal-system")
			check(0)
		}
		probe(q, seedMethod, ns)
		check(len(names))
	}
}
