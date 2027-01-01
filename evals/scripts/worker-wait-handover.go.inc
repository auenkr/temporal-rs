package migration

import (
	"context"
	"encoding/json"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"strings"
)

type handoverHistory struct {
	hs.HistoryServiceClient
	mode  string
	calls int
}

func (h *handoverHistory) GetReplicationStatus(ctx context.Context, req *hs.GetReplicationStatusRequest, _ ...grpc.CallOption) (*hs.GetReplicationStatusResponse, error) {
	if len(req.RemoteClusters) != 1 || req.RemoteClusters[0] != "remote" || headers.GetCallerInfo(ctx) != headers.NewCallerInfo("evals-migration-handover", headers.CallerTypeAPI, "") {
		panic("incorrect request")
	}
	h.calls++
	if h.calls > 2 {
		panic("unbounded poll")
	}
	if h.mode == "offline" || (h.mode == "late-error" && h.calls == 2) {
		return nil, serviceerror.NewUnavailable("offline")
	}

	report := func(id int32, ack, target int64) *hs.ShardReplicationStatus {
		s := &hs.ShardReplicationStatus{ShardId: id, RemoteClusters: map[string]*hs.ShardReplicationStatusPerCluster{"remote": {AckedTaskId: ack}}}
		if target >= 0 {
			s.HandoverNamespaces = map[string]*hs.HandoverNamespaceInfo{"evals-migration-handover": {HandoverReplicationTaskId: target}}
		}
		return s
	}
	ready, lag := report(1, 10, 10), report(1, 9, 10)
	shards := []*hs.ShardReplicationStatus{ready}
	if h.mode == "multi" {
		shards = append(shards, report(2, 6+int64(h.calls), 8))
	} else if h.calls == 1 {
		switch h.mode {
		case "ahead":
			shards[0] = report(1, 11, 10)
		case "lag", "late-error":
			shards[0] = lag
		case "refresh":
			shards[0] = report(1, 12, -1)
		case "newer":
			shards = []*hs.ShardReplicationStatus{lag, ready}
		case "older", "count":
			shards = append(shards, lag)
		case "tie":
			shards = []*hs.ShardReplicationStatus{report(1, 10, -1), ready}
		case "tie-ready":
			shards = append(shards, report(1, 10, -1))
		case "missing":
			shards = []*hs.ShardReplicationStatus{{ShardId: 3}, {ShardId: 2}}
		case "duplicate-missing":
			shards = append(shards, &hs.ShardReplicationStatus{ShardId: 1})
		}
	}
	return &hs.GetReplicationStatusResponse{Shards: shards}, nil
}
func TestHandoverRegistry(t *testing.T) {
	var rows [][]any
	for _, route := range []struct {
		queue   string
		sharded bool
	}{
		{primitives.DefaultWorkerTaskQueue, false}, {primitives.DefaultWorkerTaskQueue, true}, {primitives.MigrationActivityTQ, false}, {primitives.MigrationShardedActivityTQ, true},
	} {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()
		h := &handoverHistory{}
		a := &activities{HistoryClient: h, Logger: log.NewNoopLogger(), MetricsHandler: metrics.NoopMetricsHandler}
		name := "WaitHandover"
		if route.sharded {
			env.RegisterActivityWithOptions(&shardedActivities{activities: a}, activity.RegisterOptions{Name: shardedActivityPrefix})
			name = shardedActivityPrefix + name
		} else {
			env.RegisterActivity(a)
		}

		var beats atomic.Int32
		env.SetOnActivityHeartbeatListener(func(_ *activity.Info, _ converter.EncodedValues) { beats.Add(1) })
		for _, mode := range []string{"equal", "ahead", "lag", "refresh", "multi", "newer", "older", "tie", "tie-ready", "missing", "duplicate-missing", "count", "offline", "late-error"} {
			h.calls = 0
			h.mode = mode
			beats.Store(0)
			req := waitHandoverRequest{Namespace: "evals-migration-handover", RemoteCluster: "remote", ShardCount: 1}
			if mode == "multi" || mode == "count" {
				req.ShardCount = 2
			}
			_, err := env.ExecuteActivity(name, req)
			var failure []any
			switch mode {
			case "count", "missing", "duplicate-missing", "offline", "late-error":
				var app *temporal.ApplicationError
				require.ErrorAs(t, err, &app)
				failure = []any{app.Type(), app.NonRetryable(), app.Message()}
			default:
				require.NoError(t, err)
			}
			expected := 1
			if mode == "lag" || mode == "refresh" || mode == "multi" || mode == "tie" || mode == "late-error" {
				expected = 2
			}
			require.Equal(t, expected, h.calls, mode)
			require.Equal(t, int32(expected-1), beats.Load(), mode)
			rows = append(rows, []any{route.queue, name, mode, h.calls, beats.Load(), failure})
		}
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("WAIT_RESULTS"), "go.json"), data, 0600))
}

// Called only once all four markers are covered, with no SDK poller in the handing-over namespace.
func TestLiveHandoverMarkers(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	ns := os.Getenv("MARKER_NAMESPACE")
	id, ok := strings.CutPrefix(ns, "evals-migration-")
	require.True(t, ok)
	require.NoError(t, uuid.Validate(id))
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	a := &activities{HistoryClient: hs.NewHistoryServiceClient(conn), Logger: log.NewNoopLogger(), MetricsHandler: metrics.NoopMetricsHandler}
	for _, route := range []struct {
		queue   string
		sharded bool
	}{{primitives.DefaultWorkerTaskQueue, false}, {primitives.DefaultWorkerTaskQueue, true}, {primitives.MigrationActivityTQ, false}, {primitives.MigrationShardedActivityTQ, true}} {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()
		name := "WaitHandover"
		if route.sharded {
			env.RegisterActivityWithOptions(&shardedActivities{activities: a}, activity.RegisterOptions{Name: shardedActivityPrefix})
			name = shardedActivityPrefix + name
		} else {
			env.RegisterActivity(a)
		}
		_, e := env.ExecuteActivity(name, waitHandoverRequest{Namespace: ns, RemoteCluster: "standby", ShardCount: 4})
		require.NoError(t, e)
		t.Logf("marker success=go queue=%s name=%s", route.queue, name)
	}
}
