package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	persistence "go.temporal.io/server/api/persistence/v1"
	restore "go.temporal.io/server/service/worker/restorenamespace"
	"google.golang.org/protobuf/proto"
)

// A single PostgreSQL statement must see both pending activities before either gate opens.
func restoreOverlap(t *testing.T, ctx context.Context, hosts *restoreHosts, runs [2]client.WorkflowRun, counts []int64) ([2]restore.RefreshHeartbeat, func(int)) {
	t.Helper()
	must := func(err error) { t.Helper(); require.NoError(t, err) }
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/temporal_restore_live?sslmode=disable")
	must(err)
	t.Cleanup(func() { db.Close(context.Background()) })
	base := func(i int) string { return filepath.Join(os.Getenv("RESULTS"), runs[i].GetID()) }
	const query = `SELECT workflow_id, run_id=uuid_send($1::text::uuid), data
FROM activity_info_maps WHERE run_id IN (uuid_send($1::text::uuid),uuid_send($2::text::uuid))`
	snapshot := func() map[int][]byte {
		rows, err := db.Query(ctx, query, runs[0].GetRunID(), runs[1].GetRunID())
		must(err)
		defer rows.Close()
		result := map[int][]byte{}
		for rows.Next() {
			var workflow string
			var first bool
			var raw []byte
			must(rows.Scan(&workflow, &first, &raw))
			i := 1
			if first {
				i = 0
			}
			require.Equal(t, runs[i].GetID(), workflow)
			require.NotContains(t, result, i)
			result[i] = raw
		}
		must(rows.Err())
		return result
	}
	decode := func(i int, raw []byte) (restore.RefreshHeartbeat, bool) {
		var info persistence.ActivityInfo
		must(proto.Unmarshal(raw, &info))
		var hb restore.RefreshHeartbeat
		if info.LastHeartbeatUpdateTime == nil || info.LastHeartbeatDetails == nil {
			return hb, false
		}
		require.Contains(t, hosts.pids, info.StartedIdentity)
		if hosts.refresh[i] == "" {
			hosts.refresh[i] = info.StartedIdentity
		}
		require.Equal(t, hosts.refresh[i], info.StartedIdentity)
		require.Equal(t, int32(1), info.Attempt)
		must(converter.GetDefaultDataConverter().FromPayloads(info.LastHeartbeatDetails, &hb))
		return hb, len(hb.PageToken) > 0
	}
	var saved [2]restore.RefreshHeartbeat
	deadline := time.Now().Add(90 * time.Second)
	for {
		require.True(t, time.Now().Before(deadline), "both checkpoints must coexist")
		ready := 0
		raw := snapshot()
		for i, row := range raw {
			token, err := os.ReadFile(base(i) + ".token")
			if os.IsNotExist(err) {
				continue
			}
			must(err)
			hb, ok := decode(i, row)
			if !ok || !bytes.Equal(token, hb.PageToken) {
				continue
			}
			require.False(t, hb.ListingDone)
			require.False(t, hb.RefreshStartTime.IsZero())
			require.Equal(t, restore.RefreshStats{TotalEstimate: counts[i], ProcessedCount: int64(i + 1), RefreshStartTime: hb.RefreshStartTime}, hb.RefreshStats)
			saved[i] = hb
			ready++
		}
		if ready == 2 {
			if len(hosts.pids) == 2 {
				require.NotEqual(t, hosts.refresh[0], hosts.refresh[1])
			}
			require.NotEqual(t, saved[0].PageToken, saved[1].PageToken)
			for i, row := range raw {
				must(os.WriteFile(base(i)+".pb", row, 0600))
				t.Logf("simultaneous SQL owner=%s run=%s id=%s processed=%d/%d token=%d bytes", hosts.refresh[i], runs[i].GetRunID(), runs[i].GetID(), saved[i].ProcessedCount, counts[i], len(saved[i].PageToken))
			}
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	return saved, func(i int) {
		t.Helper()
		raw := snapshot()
		require.Len(t, raw, i+1)
		if i < 0 {
			t.Log("both checkpoint rows drained")
			return
		}
		for j := 0; j <= i; j++ {
			hb, ok := decode(j, raw[j])
			require.True(t, ok)
			require.Equal(t, saved[j], hb)
		}
		if i == 0 {
			must(os.WriteFile(base(0)+".remaining.pb", raw[0], 0600))
			t.Log("second row drained, first checkpoint unchanged")
		}
		must(os.WriteFile(base(i)+".release", nil, 0600))
	}
}
