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
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type waitHistory struct {
	hs.HistoryServiceClient
	mode  string
	calls int
}

func (h *waitHistory) GetReplicationStatus(ctx context.Context, req *hs.GetReplicationStatusRequest, _ ...grpc.CallOption) (*hs.GetReplicationStatusResponse, error) {
	if len(req.RemoteClusters) != 1 || req.RemoteClusters[0] != "remote" || headers.GetCallerInfo(ctx) != headers.SystemPreemptableCallerInfo {
		panic("incorrect request")
	}
	h.calls++
	if h.calls > 2 {
		panic("unbounded poll")
	}
	if h.mode == "offline" || (h.mode == "late-error" && h.calls == 2) {
		return nil, serviceerror.NewUnavailable("offline")
	}
	progress := &hs.ShardReplicationStatusPerCluster{AckedTaskId: 7, AckedTaskVisibilityTime: &timestamppb.Timestamp{Nanos: 10}}
	shard := &hs.ShardReplicationStatus{ShardId: 1, MaxReplicationTaskId: 10, MaxReplicationTaskVisibilityTime: &timestamppb.Timestamp{Nanos: 20}, RemoteClusters: map[string]*hs.ShardReplicationStatusPerCluster{"remote": progress}}
	resp := &hs.GetReplicationStatusResponse{Shards: []*hs.ShardReplicationStatus{shard}}
	switch h.mode {
	case "tasks":
		progress.AckedTaskId = 8
	case "time", "null-map":
		progress.AckedTaskVisibilityTime.Nanos = 11
	case "minimum":
		progress.AckedTaskId = 6
		progress.AckedTaskVisibilityTime.Nanos = 20
	case "unset":
		progress.AckedTaskId = 0
		progress.AckedTaskVisibilityTime = nil
	case "initialized":
		progress.AckedTaskId = 0
	case "missing":
		resp.Shards = []*hs.ShardReplicationStatus{{ShardId: 3}, shard, {ShardId: 2}}
	}
	if h.calls == 2 || h.mode == "equal" {
		progress.AckedTaskId = 10
	}
	return resp, nil
}

func TestWaitRegistry(t *testing.T) {
	var rows [][]any
	for _, route := range []struct {
		queue   string
		sharded bool
	}{
		{primitives.DefaultWorkerTaskQueue, false}, {primitives.DefaultWorkerTaskQueue, true}, {primitives.MigrationActivityTQ, false}, {primitives.MigrationShardedActivityTQ, true},
	} {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()
		h := &waitHistory{}
		a := &activities{HistoryClient: h, Logger: log.NewNoopLogger(), MetricsHandler: metrics.NoopMetricsHandler}
		name := "WaitReplication"
		if route.sharded {
			env.RegisterActivityWithOptions(&shardedActivities{activities: a}, activity.RegisterOptions{Name: shardedActivityPrefix})
			name = shardedActivityPrefix + name
		} else {
			env.RegisterActivity(a)
		}

		var beats atomic.Int32
		env.SetOnActivityHeartbeatListener(func(_ *activity.Info, _ converter.EncodedValues) { beats.Add(1) })
		for _, mode := range []string{"equal", "tasks", "time", "lag", "minimum", "unset", "initialized", "null-map", "count", "missing", "offline", "late-error"} {
			h.calls = 0
			h.mode = mode
			beats.Store(0)
			req := WaitReplicationRequest{Namespace: "evals-migration-wait", RemoteCluster: "remote", ShardCount: 1, WaitForTaskIds: map[int32]int64{1: 7}, AllowedLaggingTasks: 2, AllowedLagging: 9 * time.Nanosecond}
			switch mode {
			case "equal":
				req.WaitForTaskIds[1] = 99
			case "unset", "initialized":
				req.WaitForTaskIds = nil
				req.AllowedLaggingTasks = 10
			case "null-map":
				req.WaitForTaskIds = nil
			case "count":
				req.ShardCount = 2
			case "missing":
				req.ShardCount = 3
			}
			_, err := env.ExecuteActivity(name, req)
			var failure []any
			switch mode {
			case "count", "missing", "offline", "late-error":
				var app *temporal.ApplicationError
				require.ErrorAs(t, err, &app)
				failure = []any{app.Type(), app.NonRetryable(), app.Message()}
			default:
				require.NoError(t, err)
			}
			expected := 1
			if mode == "lag" || mode == "minimum" || mode == "unset" || mode == "late-error" {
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
