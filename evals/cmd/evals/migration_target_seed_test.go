package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"

	"github.com/google/uuid"
	persist "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

const targetMethod = "ShardedDescribeTargetCluster"

var targetCounts = map[string]int32{"evals-migration-west": 32, "evals-migration-zero": 0, "evals-migration-negative": -3}

// Called only after the disposable database guard. No connection
// or replication is enabled. Include invalid counts to exercise persisted metadata.
func seedTargetClusters(t *testing.T, ctx context.Context, database string) {
	t.Helper()
	for i, name := range []string{"evals-migration-west", "evals-migration-zero", "evals-migration-negative"} {
		row := &persist.ClusterMetadata{ClusterName: name, ClusterId: uuid.NewString(), InitialFailoverVersion: int64(i + 2), FailoverVersionIncrement: 10, HistoryShardCount: targetCounts[name]}
		raw, err := proto.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		query := fmt.Sprintf("INSERT INTO cluster_metadata_info (metadata_partition,cluster_name,data,data_encoding,version) VALUES (0,'%s',decode('%x','hex'),'Proto3',1)", name, raw)
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", database, "-c", query)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("seed target %v %s", err, out)
		}
	}
}
