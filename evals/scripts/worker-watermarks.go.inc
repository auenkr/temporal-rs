package migration

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type watermarkHistory struct {
	hs.HistoryServiceClient
	mode  string
	calls [][]string
}

func (h *watermarkHistory) GetReplicationStatus(ctx context.Context, req *hs.GetReplicationStatusRequest, _ ...grpc.CallOption) (*hs.GetReplicationStatusResponse, error) {
	if !proto.Equal(req, &hs.GetReplicationStatusRequest{}) {
		panic("unexpected filter")
	}
	caller := headers.GetCallerInfo(ctx)
	h.calls = append(h.calls, []string{caller.CallerName, caller.CallerType, caller.CallOrigin})
	var resp hs.GetReplicationStatusResponse
	switch h.mode {
	case "empty":
	case "sparse":
		resp.Shards = []*hs.ShardReplicationStatus{{ShardId: 2, MaxReplicationTaskId: math.MaxInt64}, {ShardId: 10, MaxReplicationTaskId: 0}, {ShardId: 1, MaxReplicationTaskId: -1}}
	case "duplicate":
		resp.Shards = []*hs.ShardReplicationStatus{{ShardId: 9, MaxReplicationTaskId: 77}, {ShardId: 9, MaxReplicationTaskId: 13}}
	case "offline":
		return nil, serviceerror.NewUnavailable("offline")
	case "missing":
		return nil, serviceerror.NewNotFound("missing")
	}
	return &resp, nil
}

func TestWatermarkRegistry(t *testing.T) {
	var rows [][]any
	for _, route := range []struct {
		queue   string
		sharded bool
	}{
		{primitives.DefaultWorkerTaskQueue, false}, {primitives.DefaultWorkerTaskQueue, true}, {primitives.MigrationActivityTQ, false}, {primitives.MigrationShardedActivityTQ, true},
	} {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()
		h := &watermarkHistory{}
		a := &activities{HistoryClient: h}
		name := "GetMaxReplicationTaskIDs"
		if route.sharded {
			env.RegisterActivityWithOptions(&shardedActivities{activities: a}, activity.RegisterOptions{Name: shardedActivityPrefix})
			name = shardedActivityPrefix + name
		} else {
			env.RegisterActivity(a)
		}
		for _, mode := range []string{"empty", "sparse", "duplicate", "offline", "missing"} {
			h.calls = nil
			h.mode = mode
			result, err := env.ExecuteActivity(name)
			require.Len(t, h.calls, 1)
			var output string
			var failure []any
			if mode == "offline" || mode == "missing" {
				var app *temporal.ApplicationError
				require.ErrorAs(t, err, &app)
				failure = []any{app.Type(), app.NonRetryable(), app.Message()}
			} else {
				require.NoError(t, err)
				var status ReplicationStatus
				require.NoError(t, result.Get(&status))
				require.NotNil(t, status.MaxReplicationTaskIds)
				raw, err := json.Marshal(status)
				require.NoError(t, err)
				output = string(raw)
			}
			rows = append(rows, []any{route.queue, name, mode, h.calls, output, failure})
		}
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("WATERMARK_RESULTS"), "go.json"), data, 0600))
}
