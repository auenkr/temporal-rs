package filestore

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/server/common/archiver"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRustHistoryPage(t *testing.T) {
	dir := os.Getenv("ARCHIVE_DIR")
	require.NotEmpty(t, dir)
	uri, err := archiver.NewURI("file://" + dir)
	require.NoError(t, err)
	request := &archiver.GetHistoryRequest{NamespaceID: "ns", WorkflowID: "workflow/雪", RunID: "run", PageSize: 2}
	store := &historyArchiver{}
	if source := os.Getenv("READ_RUST"); source != "" {
		rustURI, err := archiver.NewURI("file://" + filepath.Join(dir, source))
		require.NoError(t, err)
		for pageIndex := 0; pageIndex < 2; pageIndex++ {
			want, err := store.Get(t.Context(), uri, request)
			require.NoError(t, err)
			got, err := store.Get(t.Context(), rustURI, request)
			require.NoError(t, err)
			require.Equal(t, want.NextPageToken, got.NextPageToken)
			require.Len(t, got.HistoryBatches, len(want.HistoryBatches))
			for index, batch := range want.HistoryBatches {
				require.True(t, proto.Equal(batch, got.HistoryBatches[index]))
			}
			request.NextPageToken = got.NextPageToken
		}
		require.Empty(t, request.NextPageToken)
		request.NextPageToken, err = os.ReadFile(filepath.Join(dir, "rust.token"))
		require.NoError(t, err)
		page, err := store.Get(t.Context(), rustURI, request)
		require.NoError(t, err)
		require.Len(t, page.HistoryBatches, 1)
		require.EqualValues(t, 4, page.HistoryBatches[0].Events[0].EventId)
		require.Empty(t, page.NextPageToken)
		return
	}
	batch := func(ids ...int64) *historypb.History {
		history := &historypb.History{}
		for _, id := range ids {
			if id == 1 {
				start := &historypb.WorkflowExecutionStartedEventAttributes{
					PropagatedNexusSerializationContext: &nexuspb.PropagatedSerializationContext{Endpoint: "archive"},
				}
				history.Events = append(history.Events, &historypb.HistoryEvent{
					EventId:    id,
					Version:    10,
					EventType:  enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
					Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: start},
				})
				continue
			}
			history.Events = append(history.Events, &historypb.HistoryEvent{
				EventId:   id,
				Version:   10,
				EventTime: &timestamppb.Timestamp{Seconds: 1700000000, Nanos: 123456789},
				EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
				Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{
					MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
						MarkerName: "fixture",
						Details: map[string]*commonpb.Payloads{
							"bytes": {Payloads: []*commonpb.Payload{{Data: []byte{0, 255, byte(id)}}}},
						},
					},
				},
			})
		}
		return history
	}
	for version, batches := range map[int64][]*historypb.History{9: {batch(99)}, 10: {batch(1), batch(2, 3), batch(4)}} {
		data, err := encodeHistories(batches)
		require.NoError(t, err)
		name := constructHistoryFilename(request.NamespaceID, request.WorkflowID, request.RunID, version)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0600))
		frontend := constructHistoryFilename("test-namespace-id", "workflow-id", "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b", version)
		require.NoError(t, os.WriteFile(filepath.Join(dir, frontend), data, 0600))
	}
	page, err := store.Get(t.Context(), uri, request)
	require.NoError(t, err)
	require.Len(t, page.HistoryBatches, 2)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.token"), page.NextPageToken, 0600))
}
