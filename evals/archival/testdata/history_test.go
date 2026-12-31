package filestore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	archiverpb "go.temporal.io/server/api/archiver/v1"
	"go.temporal.io/server/common/archiver"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/searchattribute"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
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
	compareFilters(t, store, uri, dir, source, record)
	compareMixedVisibility(t, store, dir, source, record)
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

func compareMixedVisibility(t *testing.T, store *visibilityArchiver, dir, source string, base *archiverpb.VisibilityRecord) {
	t.Helper()
	uri, err := archiver.NewURI("file://" + dir)
	require.NoError(t, err)
	query := "CloseTime > 1700000001123456789 AND CloseTime <= '2023-11-14T22:13:21.123456793Z'"
	request := &archiver.QueryVisibilityRequest{NamespaceID: "mixed", Query: query, PageSize: 1}
	if source == "" {
		for _, offset := range []int{0, 1, 2, 4, 5} {
			record := proto.Clone(base).(*archiverpb.VisibilityRecord)
			record.NamespaceId = "mixed"
			record.RunId = fmt.Sprintf("go-%d", offset)
			record.CloseTime.Nanos += int32(offset)
			require.NoError(t, store.Archive(t.Context(), uri, record))
		}
		first, err := store.Query(t.Context(), uri, request, searchattribute.TestNameTypeMap())
		require.NoError(t, err)
		require.Len(t, first.Executions, 1)
		require.Equal(t, "go-4", first.Executions[0].Execution.RunId)
		require.NotEmpty(t, first.NextPageToken)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "mixed-go.token"), first.NextPageToken, 0600))
		return
	}
	token, err := os.ReadFile(filepath.Join(dir, "mixed-go.token"))
	require.NoError(t, err)
	token = bytes.ReplaceAll(token, []byte("LastCloseTime"), []byte("lastCloseTime"))
	request.NextPageToken = bytes.ReplaceAll(token, []byte("LastRunID"), []byte("lastRunId"))
	request.PageSize = 2
	middle, err := store.Query(t.Context(), uri, request, searchattribute.TestNameTypeMap())
	require.NoError(t, err)
	require.Len(t, middle.Executions, 2)
	require.Equal(t, "rust-3", middle.Executions[0].Execution.RunId)
	request.NextPageToken, err = os.ReadFile(filepath.Join(dir, "mixed-rust.token"))
	require.NoError(t, err)
	require.Equal(t, middle.NextPageToken, request.NextPageToken)
	last, err := store.Query(t.Context(), uri, request, searchattribute.TestNameTypeMap())
	require.NoError(t, err)
	require.Len(t, last.Executions, 2)
	require.ElementsMatch(t, []string{"go-2", "rust-2"}, []string{middle.Executions[1].Execution.RunId, last.Executions[0].Execution.RunId})
	require.Equal(t, "go-1", last.Executions[1].Execution.RunId)
	require.NotEmpty(t, last.NextPageToken)
	request.NextPageToken = last.NextPageToken
	end, err := store.Query(t.Context(), uri, request, searchattribute.TestNameTypeMap())
	require.NoError(t, err)
	require.Empty(t, end.Executions)
	require.Empty(t, end.NextPageToken)
}

func compareFilters(t *testing.T, store *visibilityArchiver, uri archiver.URI, dir, source string, base *archiverpb.VisibilityRecord) {
	t.Helper()
	records := map[string]*archiverpb.VisibilityRecord{}
	for index, code := range []int32{2, 3, 4, 5, 6, 7, 2, 3, 2, 2, 2, 2, 2, 2, 2} {
		record := proto.Clone(base).(*archiverpb.VisibilityRecord)
		record.NamespaceId = "filters"
		record.RunId = fmt.Sprintf("run-%d", index)
		record.Status = enumspb.WorkflowExecutionStatus(code)
		record.CloseTime = timestamppb.New(base.CloseTime.AsTime().Add(time.Duration(index / 2)))
		if index == 10 {
			record.WorkflowId = "workflow/other"
		}
		if index%2 == 1 {
			record.WorkflowTypeName = "alternate"
		}
		records[record.RunId] = record
		if source == "" {
			require.NoError(t, store.Archive(t.Context(), uri, record))
		}
	}
	type result struct {
		Query  string
		Input  string
		Output string
		Runs   []string
		Error  string
	}
	var results []result
	var tokens []string
	if source != "" {
		data, err := os.ReadFile(filepath.Join(dir, "rust.filtered.json"))
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(data, &tokens))
	}
	const combined = "WorkflowId='workflow/雪' AND WorkflowType='sample' AND ExecutionStatus='Completed' AND "
	for _, query := range []string{
		combined + "CloseTime > 1700000001123456789 AND CloseTime <= 1700000001123456795",
		combined + "CloseTime > '2023-11-15T0:13:21.123456789+02:00' AND CloseTime <= '2023-11-15T0:13:21.123456795+02:00'",
		`WorkflowId = "workflow/雪"`, `RunId = 'run-3'`, `RunId = 'missing'`, `WorkflowType = 'sample'`,
		`(WorkflowType = 'sample' AND (WorkflowId='workflow/雪' AND ExecutionStatus = 2))`,
		`ExecutionStatus = ' COMPLETED '`, `ExecutionStatus = 'Failed'`, `ExecutionStatus = 'Canceled'`,
		`ExecutionStatus = 'Terminated'`, `ExecutionStatus = 'continued_as_new'`, `ExecutionStatus = 'TimedOut'`,
		`ExecutionStatus = '6'`, `ExecutionStatus = 7`, `ExecutionStatus = 'timed_out'`, `ExecutionStatus = 'ContinuedAsNew'`,
		`CloseTime = 1700000001123456790`, `CloseTime > 1700000001123456789 AND CloseTime <= 1700000001123456792`,
		`CloseTime >= '2023-11-14T22:13:21.12345679Z' AND CloseTime < '2023-11-14T23:13:21.123456793+01:00'`,
		`RunId='run-1' AND RunId='run-2'`, `ExecutionStatus=2 AND ExecutionStatus=3`, `CloseTime < 1`,
		`WorkflowId=1`, `WorkflowType > 'x'`, `ExecutionStatus='Running'`, `ExecutionStatus=8`,
		`CloseTime != 1`, `CloseTime = 'bad'`, `WorkflowId = RunId`, `workflowid = 'x'`,
		`WorkflowType='sample' OR RunId='run-1'`, `StartTime=1`, `RunId IN ('x', 'y')`, `RunId =`,
	} {
		request := &archiver.QueryVisibilityRequest{NamespaceID: "filters", Query: query, PageSize: 2}
		for pageIndex := 0; ; pageIndex++ {
			require.Less(t, pageIndex, len(records)+1)
			result := result{Query: query, Input: string(request.NextPageToken), Runs: []string{}}
			page, err := store.Query(t.Context(), uri, request, searchattribute.TestNameTypeMap())
			if err != nil {
				require.Equal(t, codes.InvalidArgument, serviceerror.ToStatus(err).Code(), query)
				result.Error = serviceerror.ToStatus(err).Message()
			} else {
				for _, info := range page.Executions {
					run := info.Execution.RunId
					want, err := convertToExecutionInfo(records[run], searchattribute.TestNameTypeMap())
					require.NoError(t, err)
					require.True(t, proto.Equal(info, want), query)
					result.Runs = append(result.Runs, run)
				}
				result.Output = string(page.NextPageToken)
			}
			if strings.HasPrefix(query, combined) {
				require.Empty(t, result.Error)
				want := [][]string{{"run-12", "run-8"}, {"run-6"}}
				require.Less(t, pageIndex, len(want))
				require.Equal(t, want[pageIndex], result.Runs)
				require.Equal(t, pageIndex == 1, result.Output == "")
			}
			if source != "" {
				require.Equal(t, result.Output, tokens[len(results)], query)
				result.Output = tokens[len(results)]
			}
			results = append(results, result)
			if result.Output == "" {
				break
			}
			request.NextPageToken = []byte(result.Output)
		}
	}
	path := filepath.Join(dir, "go.filtered.json")
	data, err := json.Marshal(results)
	require.NoError(t, err)
	if source == "" {
		require.NoError(t, os.WriteFile(path, data, 0600))
	} else {
		want, err := os.ReadFile(path)
		require.NoError(t, err)
		require.JSONEq(t, string(want), string(data))
	}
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
		if source == "rust" {
			finishInterruptedRead(t, dir, uri, rustURI)
		}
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
	sequence := []*historypb.History{batch(1, 2), batch(3), batch(4, 5, 6), batch(7), batch(8, 9), batch(10)}
	writeSequence := func() {
		iterator := archiver.NewMockHistoryIterator(gomock.NewController(t))
		gomock.InOrder(
			iterator.EXPECT().HasNext().Return(true),
			iterator.EXPECT().Next(gomock.Any()).Return(&archiverpb.HistoryBlob{
				Header: &archiverpb.HistoryBlobHeader{}, Body: sequence[:3],
			}, nil),
			iterator.EXPECT().HasNext().Return(true),
			iterator.EXPECT().Next(gomock.Any()).Return(&archiverpb.HistoryBlob{
				Header: &archiverpb.HistoryBlobHeader{IsLast: true}, Body: sequence[3:],
			}, nil),
			iterator.EXPECT().HasNext().Return(false),
		)
		writer := &historyArchiver{logger: log.NewNoopLogger(), historyIterator: iterator, fileMode: 0600, dirMode: 0700}
		require.NoError(t, writer.Archive(t.Context(), uri, &archiver.ArchiveHistoryRequest{
			NamespaceID: "ns", Namespace: "archive", WorkflowID: "workflow/雪", RunID: "interrupted",
			BranchToken: []byte("fixture"), CloseFailoverVersion: 10, NextEventID: 11,
		}))
	}
	writeSequence()
	path := filepath.Join(dir, constructHistoryFilename("ns", "workflow/雪", "interrupted", 10))
	complete, err := os.ReadFile(path)
	require.NoError(t, err)
	// Reproduce the partial destination left by an interrupted in-place write.
	require.NoError(t, os.Truncate(path, int64(len(complete)/2)))
	start := &archiver.GetHistoryRequest{NamespaceID: "ns", WorkflowID: "workflow/雪", RunID: "interrupted", PageSize: 1}
	_, err = store.Get(t.Context(), uri, start)
	require.Error(t, err)
	writeSequence()
	first, err := store.Get(t.Context(), uri, start)
	require.NoError(t, err)
	require.Len(t, first.HistoryBatches, 1)
	require.True(t, proto.Equal(sequence[0], first.HistoryBatches[0]))
	require.NotEmpty(t, first.NextPageToken)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "interrupt-go.token"), first.NextPageToken, 0600))
	start.NextPageToken, start.PageSize = first.NextPageToken, 3
	middle, err := store.Get(t.Context(), uri, start)
	require.NoError(t, err)
	require.Len(t, middle.HistoryBatches, 2)
	require.NotEmpty(t, middle.NextPageToken)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "interrupt-want.token"), middle.NextPageToken, 0600))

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

	request.NextPageToken = []byte(`{"closeFailoverVersion":10,"nextBatchIdx":1}`)
	resumed, err := store.Get(t.Context(), uri, request)
	require.NoError(t, err)
	require.Len(t, resumed.HistoryBatches, 1)
	require.True(t, proto.Equal(page.HistoryBatches[1], resumed.HistoryBatches[0]))
	require.Equal(t, page.NextPageToken, resumed.NextPageToken)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "camel.token"), request.NextPageToken, 0600))

	request.NextPageToken = []byte(`{"CloseFailoverVersion":10,"NextBatchIdx":null}`)
	restarted, err := store.Get(t.Context(), uri, request)
	require.NoError(t, err)
	require.Len(t, restarted.HistoryBatches, len(page.HistoryBatches))
	for i, want := range page.HistoryBatches {
		require.True(t, proto.Equal(want, restarted.HistoryBatches[i]))
	}
	require.Equal(t, page.NextPageToken, restarted.NextPageToken)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "null-index.token"), request.NextPageToken, 0600))
	request.NextPageToken = []byte(`{"CloseFailoverVersion":10,"NextBatchIdx":"0"}`)
	_, err = store.Get(t.Context(), uri, request)
	require.Equal(t, codes.InvalidArgument, serviceerror.ToStatus(err).Code())
	require.EqualError(t, err, archiver.ErrNextPageTokenCorrupted.Error())
}

func finishInterruptedRead(t *testing.T, dir string, original, rewritten archiver.URI) {
	t.Helper()
	store := &historyArchiver{}
	request := &archiver.GetHistoryRequest{NamespaceID: "ns", WorkflowID: "workflow/雪", RunID: "interrupted", PageSize: 10}
	all, err := store.Get(t.Context(), original, request)
	require.NoError(t, err)
	require.Len(t, all.HistoryBatches, 6)
	request.PageSize = 1
	first, err := store.Get(t.Context(), rewritten, request)
	require.NoError(t, err)
	require.Len(t, first.HistoryBatches, 1)
	require.True(t, proto.Equal(all.HistoryBatches[0], first.HistoryBatches[0]))
	require.NotEmpty(t, first.NextPageToken)
	request.NextPageToken, request.PageSize = first.NextPageToken, 3
	middle, err := store.Get(t.Context(), rewritten, request)
	require.NoError(t, err)
	require.Len(t, middle.HistoryBatches, 2)
	for i, batch := range middle.HistoryBatches {
		require.True(t, proto.Equal(all.HistoryBatches[i+1], batch))
	}
	request.NextPageToken, err = os.ReadFile(filepath.Join(dir, "interrupt-rust.token"))
	require.NoError(t, err)
	require.Equal(t, middle.NextPageToken, request.NextPageToken)
	request.PageSize = 2
	page, err := store.Get(t.Context(), rewritten, request)
	require.NoError(t, err)
	require.Len(t, page.HistoryBatches, 2)
	require.NotEmpty(t, page.NextPageToken)
	request.NextPageToken, request.PageSize = page.NextPageToken, 10
	last, err := store.Get(t.Context(), rewritten, request)
	require.NoError(t, err)
	require.Len(t, last.HistoryBatches, 1)
	require.Empty(t, last.NextPageToken)
	for i, batch := range append(page.HistoryBatches, last.HistoryBatches...) {
		require.True(t, proto.Equal(all.HistoryBatches[i+3], batch))
	}
}
