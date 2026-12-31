package s3store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	archiverpb "go.temporal.io/server/api/archiver/v1"
	"go.temporal.io/server/common/archiver"
	"go.temporal.io/server/common/codec"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
)

func TestHeartbeatWorker(t *testing.T) {
	dir, queue := os.Getenv("ARCHIVE_DIR"), os.Getenv("QUEUE")
	var batches []*historypb.History
	for id := int64(1); id <= 3; id++ {
		e := &historypb.HistoryEvent{EventId: id, Version: 10}
		if id < 3 {
			e.Attributes = &historypb.HistoryEvent_MarkerRecordedEventAttributes{
				MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{MarkerName: strings.Repeat("x", 2200000)},
			}
		}
		batches = append(batches, &historypb.History{Events: []*historypb.HistoryEvent{e}})
	}
	if queue == "" {
		data, err := Encode(&archiverpb.HistoryBlob{Body: batches})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "source"), data, 0600))
		return
	}
	manager := persistence.NewMockExecutionManager(gomock.NewController(t))
	var reads []int64
	manager.EXPECT().ReadHistoryBranchByBatch(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, r *persistence.ReadHistoryBranchRequest) (*persistence.ReadHistoryBranchByBatchResponse, error) {
			reads = append(reads, r.MinEventID)
			if r.MinEventID > 3 {
				return nil, serviceerror.NewNotFound("end")
			}
			return &persistence.ReadHistoryBranchByBatchResponse{History: batches[r.MinEventID-1:]}, nil
		}).AnyTimes()
	store := &historyArchiver{executionManager: manager, s3cli: fixtureStore(t).s3cli, logger: log.NewNoopLogger(), metricsHandler: metrics.NoopMetricsHandler}
	uri, err := archiver.NewURI("s3://bucket/archive")
	require.NoError(t, err)
	req := &archiver.ArchiveHistoryRequest{NamespaceID: "ns", Namespace: "fixture", WorkflowID: "wf", RunID: queue, BranchToken: []byte("branch"), CloseFailoverVersion: 10, NextEventID: 4}
	if os.Getenv("VERIFY") == "yes" {
		it := archiver.NewHistoryIterator(req, manager, targetHistoryBlobSize)
		for i := range 3 {
			want, err := it.Next(t.Context())
			require.NoError(t, err)
			data, err := Download(t.Context(), store.s3cli, uri, constructHistoryKey(uri.Path(), "ns", "wf", queue, 10, i))
			require.NoError(t, err)
			got := &archiverpb.HistoryBlob{}
			require.NoError(t, codec.NewJSONPBEncoder().Decode(data, got))
			require.True(t, proto.Equal(want, got))
		}
		return
	}
	c, err := client.Dial(client.Options{HostPort: os.Getenv("FRONTEND"), Namespace: os.Getenv("NS")})
	require.NoError(t, err)
	w := worker.New(c, queue, worker.Options{DisableWorkflowWorker: true})
	w.RegisterActivityWithOptions(func(ctx context.Context) error {
		info := activity.GetInfo(ctx)
		var saved uploadProgress
		if info.Attempt == 2 {
			if err := activity.GetHeartbeatDetails(ctx, &saved); err != nil || saved.BatchIdx != 1 {
				return fmt.Errorf("missing retry progress %v", err)
			}
		}
		if err := store.Archive(ctx, uri, req, archiver.GetHeartbeatArchiveOption()); err != nil {
			return err
		}
		if info.Attempt != 2 || len(reads) == 0 || reads[0] != 2 {
			return fmt.Errorf("unexpected attempt %d reads %v", info.Attempt, reads)
		}
		return nil
	}, activity.RegisterOptions{Name: "ArchiveProbe"})
	require.NoError(t, w.Start())
	select {}
}
