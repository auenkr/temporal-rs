//go:build migrationpoll

package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/client"
	persist "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"google.golang.org/protobuf/proto"
)

type targetProbe struct {
	cli                     client.Client
	kind, owner, dir, queue string
}

// The pinned Go refresher and the running Rust Worker read the same rows.
// Only ListClusterMetadata is needed by the Go cache.
type targetStore struct {
	persistence.ClusterMetadataManager
}

func targetSQL(ctx context.Context, query string) (string, error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_migration_poll" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		return "", fmt.Errorf("requires disposable migration database")
	}
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", "temporal_migration_poll", "-c", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("target SQL %w %s", err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

func (targetStore) ListClusterMetadata(ctx context.Context, req *persistence.ListClusterMetadataRequest) (*persistence.ListClusterMetadataResponse, error) {
	out, err := targetSQL(ctx, "SELECT version,encode(data,'hex') FROM cluster_metadata_info WHERE metadata_partition=0 ORDER BY cluster_name")
	if err != nil {
		return nil, err
	}
	result := &persistence.ListClusterMetadataResponse{}
	for _, line := range strings.Split(out, "\n") {
		v, data, ok := strings.Cut(line, "|")
		if !ok {
			return nil, fmt.Errorf("invalid metadata row")
		}
		version, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, err
		}
		raw, err := hex.DecodeString(data)
		if err != nil {
			return nil, err
		}
		row := &persist.ClusterMetadata{}
		if err := proto.Unmarshal(raw, row); err != nil {
			return nil, err
		}
		result.ClusterMetadata = append(result.ClusterMetadata, &persistence.GetClusterMetadataResponse{ClusterMetadata: row, Version: version})
	}
	if len(req.NextPageToken) != 0 || len(result.ClusterMetadata) > req.PageSize {
		return nil, fmt.Errorf("unexpected metadata pagination")
	}
	return result, nil
}

func startTargetCache(t *testing.T) cluster.Metadata {
	cache := cluster.NewMetadata(false, 10, "active", "active", map[string]cluster.ClusterInformation{"active": {InitialFailoverVersion: 1}}, targetStore{}, dynamicconfig.GetDurationPropertyFn(time.Second), log.NewNoopLogger())
	cache.Start()
	t.Cleanup(cache.Stop)
	return cache
}

func checkTargetRefresh(t *testing.T, ctx context.Context, probes []targetProbe) {
	t.Helper()
	if len(probes) != 2 {
		t.Fatal("both target owners required")
	}
	row := &persist.ClusterMetadata{ClusterName: "evals-migration-live", ClusterId: uuid.NewString(), InitialFailoverVersion: 5, FailoverVersionIncrement: 10, HistoryShardCount: 16}
	marker := &persist.ClusterMetadata{ClusterName: "evals-migration-marker", ClusterId: uuid.NewString(), InitialFailoverVersion: 6, FailoverVersionIncrement: 10, HistoryShardCount: 8}
	read := func(mode, name string, count int32, present bool) {
		for _, p := range probes {
			checkTargetRead(t, ctx, p, "refresh-"+mode, name, count, present)
		}
	}
	encode := func(r *persist.ClusterMetadata) string {
		raw, err := proto.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("decode('%x','hex')", raw)
	}
	insert := func(r *persist.ClusterMetadata) string {
		return fmt.Sprintf("INSERT INTO cluster_metadata_info (metadata_partition,cluster_name,data,data_encoding,version) VALUES (0,'%s',%s,'Proto3',1) RETURNING version;", r.ClusterName, encode(r))
	}
	update := func(old int) string {
		return fmt.Sprintf("UPDATE cluster_metadata_info SET version=version+1,data=%s WHERE metadata_partition=0 AND cluster_name='%s' AND version=%d RETURNING version;", encode(row), row.ClusterName, old)
	}
	commit := func(query, expected string) {
		got, err := targetSQL(ctx, query)
		if err != nil || got != expected {
			t.Fatalf("mutation returned %q expected %q err=%v", got, expected, err)
		}
		// Three refresh intervals, then a single strict dispatch per owner.
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(3 * time.Second):
		}
	}
	read("absent", row.ClusterName, 0, false)
	commit(insert(row), "1")
	read("insert", row.ClusterName, 16, true)
	// Both implementations ignore a version bump changing only shard count.
	// Inserting the marker atomically proves that a refresh observed this snapshot.
	row.HistoryShardCount = 64
	commit("BEGIN;"+update(1)+insert(marker)+"COMMIT;", "2\n1")
	read("marker", marker.ClusterName, 8, true)
	read("count-only", row.ClusterName, 16, true)
	row.Tags = map[string]string{"phase": "changed"}
	commit(update(2), "3")
	read("tag", row.ClusterName, 64, true)
	row.HistoryShardCount = 0
	row.Tags["phase"] = "invalid"
	commit(update(3), "4")
	read("zero", row.ClusterName, 0, true)
	commit("DELETE FROM cluster_metadata_info WHERE metadata_partition=0 AND cluster_name='evals-migration-live' AND version=4 RETURNING version", "4")
	read("delete", row.ClusterName, 0, false)
	row.ClusterId = uuid.NewString()
	row.HistoryShardCount = 128
	row.Tags = nil
	commit(insert(row), "1")
	read("reinsert", row.ClusterName, 128, true)
}
