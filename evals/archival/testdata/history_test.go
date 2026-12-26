package filestore

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/common/archiver"
)

func TestRustHistoryPage(t *testing.T) {
	dir := os.Getenv("ARCHIVE_DIR")
	require.NotEmpty(t, dir)
	uri, err := archiver.NewURI("file://" + dir)
	require.NoError(t, err)
	request := &archiver.GetHistoryRequest{NamespaceID: "ns", WorkflowID: "workflow/雪", RunID: "run", PageSize: 2}
	store := &historyArchiver{}
	if os.Getenv("READ_RUST") == "yes" {
		request.NextPageToken, err = os.ReadFile(filepath.Join(dir, "rust.token"))
		require.NoError(t, err)
		page, err := store.Get(t.Context(), uri, request)
		require.NoError(t, err)
		require.Len(t, page.HistoryBatches, 1)
		require.EqualValues(t, 4, page.HistoryBatches[0].Events[0].EventId)
		require.Empty(t, page.NextPageToken)
		return
	}
	batch := func(ids ...int64) *historypb.History {
		history := &historypb.History{}
		for _, id := range ids {
			history.Events = append(history.Events, &historypb.HistoryEvent{EventId: id})
		}
		return history
	}
	for version, batches := range map[int64][]*historypb.History{9: {batch(99)}, 10: {batch(1), batch(2, 3), batch(4)}} {
		data, err := encodeHistories(batches)
		require.NoError(t, err)
		name := constructHistoryFilename(request.NamespaceID, request.WorkflowID, request.RunID, version)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0600))
	}
	page, err := store.Get(t.Context(), uri, request)
	require.NoError(t, err)
	require.Len(t, page.HistoryBatches, 2)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.token"), page.NextPageToken, 0600))
}
