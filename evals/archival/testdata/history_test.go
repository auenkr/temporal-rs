package filestore

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	archiverpb "go.temporal.io/server/api/archiver/v1"
	"go.temporal.io/server/common/archiver"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/searchattribute"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRustVisibility(t *testing.T) {
	dir := os.Getenv("ARCHIVE_DIR")
	require.NotEmpty(t, dir)
	source := os.Getenv("READ_RUST")
	if source == "sqlite" {
		return
	}
	uri, err := archiver.NewURI("file://" + filepath.Join(dir, source))
	require.NoError(t, err)
	store := &visibilityArchiver{logger: log.NewNoopLogger(), fileMode: 0600, dirMode: 0700, queryParser: NewQueryParser()}
	start := time.Unix(1700000000, 123456789)
	record := &archiverpb.VisibilityRecord{
		NamespaceId: "ns", Namespace: "archive", WorkflowId: "workflow/雪", RunId: "run", WorkflowTypeName: "sample",
		StartTime: timestamppb.New(start), ExecutionTime: timestamppb.New(start), CloseTime: timestamppb.New(start.Add(time.Second)),
		ExecutionDuration: durationpb.New(time.Second), Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, HistoryLength: 4,
		Memo:               &commonpb.Memo{Fields: map[string]*commonpb.Payload{"key": {Data: []byte{0, 255}}}},
		SearchAttributes:   map[string]string{"CustomKeywordField": "雪"},
		HistoryArchivalUri: "file:///history",
	}
	if source == "" {
		require.NoError(t, store.Archive(t.Context(), uri, record))
		other := proto.Clone(record).(*archiverpb.VisibilityRecord)
		other.RunId = "other"
		require.NoError(t, store.Archive(t.Context(), uri, other))
	}
	name := constructVisibilityFilename(record.CloseTime.AsTime(), record.RunId)
	data, err := os.ReadFile(filepath.Join(dir, source, record.NamespaceId, name))
	require.NoError(t, err)
	got, err := decodeVisibilityRecord(data)
	require.NoError(t, err)
	require.True(t, proto.Equal(record, got))
	request := &archiver.QueryVisibilityRequest{NamespaceID: "ns", PageSize: 1}
	page, err := store.Query(t.Context(), uri, request, searchattribute.TestNameTypeMap())
	require.NoError(t, err)
	require.Len(t, page.Executions, 1)
	if source == "" {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "go.visibility.token"), page.NextPageToken, 0600))
		return
	}
	request.NextPageToken, err = os.ReadFile(filepath.Join(dir, "rust.visibility.token"))
	require.NoError(t, err)
	require.Equal(t, page.NextPageToken, request.NextPageToken)
	next, err := store.Query(t.Context(), uri, request, searchattribute.TestNameTypeMap())
	require.NoError(t, err)
	require.Len(t, next.Executions, 1)
	require.NotEqual(t, page.Executions[0].Execution.RunId, next.Executions[0].Execution.RunId)
}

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
