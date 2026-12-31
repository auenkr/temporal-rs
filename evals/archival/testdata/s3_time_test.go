package s3store

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	archiverpb "go.temporal.io/server/api/archiver/v1"
	"go.temporal.io/server/common/archiver"
	"go.temporal.io/server/common/codec"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/searchattribute"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Exercise only the parser and key builder. No bucket or client is needed.
func TestRustS3Time(t *testing.T) {
	dir := os.Getenv("ARCHIVE_DIR")
	require.NotEmpty(t, dir)
	type result struct{ Query, Prefix, Error string }
	var cases []result
	parser := NewQueryParser()
	for _, condition := range []string{
		"CloseTime='2023-11-15T00:13:21.123456789+02:00' AND SearchPrecision='Day'",
		"StartTime='2023-11-14T23:59:59-03:30' AND SearchPrecision='Hour'",
		"CloseTime='2023-11-15T0:13:21+02:00' AND SearchPrecision='Minute'",
		"StartTime='2023-11-15T7:08:09.123456789Z' AND SearchPrecision='Second'",
		"CloseTime=1700000001123456789 AND SearchPrecision='Second'",
		"CloseTime='2023-11-15T00:00:00Z'",
		"SearchPrecision='Day'",
		"StartTime=1 AND SearchPrecision='hour'",
		"StartTime=1 AND SearchPrecision='Hour' AND SearchPrecision='Minute'",
		"StartTime=1 AND CloseTime=2 AND SearchPrecision='Day'",
		"CloseTime>1 AND SearchPrecision='Day'",
		"CloseTime='2023-11-15T25:00:00Z' AND SearchPrecision='Day'",
	} {
		row := result{Query: "WorkflowId='fixture' AND " + condition}
		parsed, err := parser.Parse(row.Query)
		if err != nil {
			row.Error = err.Error()
		} else {
			key, stamp := secondaryIndexKeyCloseTimeout, parsed.closeTime
			if parsed.startTime != nil {
				key, stamp = secondaryIndexKeyStartTimeout, parsed.startTime
			}
			prefix := constructTimeBasedSearchKey("", "ns", primaryIndexKeyWorkflowID, *parsed.workflowID, key, *stamp, *parsed.searchPrecision)
			row.Prefix = strings.TrimPrefix(prefix, "ns/visibility/")
		}
		cases = append(cases, row)
	}
	data, err := json.Marshal(cases)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "s3-time.json"), data, 0600))
}

func fixtureStore(t *testing.T) *visibilityArchiver {
	endpoint := os.Getenv("S3_FIXTURE")
	require.True(t, strings.HasPrefix(endpoint, "http://127.0.0.1:"))
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint), UsePathStyle: true,
		Region: "us-east-1", Credentials: aws.AnonymousCredentials{},
	})
	store := &visibilityArchiver{s3cli: client, queryParser: NewQueryParser()}
	store.logger = log.NewNoopLogger()
	store.metricsHandler = metrics.NoopMetricsHandler
	return store
}

func TestRustS3Pages(t *testing.T) {
	dir := os.Getenv("ARCHIVE_DIR")
	store := fixtureStore(t)
	uri, err := archiver.NewURI("s3://bucket/archive")
	require.NoError(t, err)
	checkWriterRetry(t, store, uri, dir)
	checkHistoryParts(t, store.s3cli, uri, dir)
	page := func(query string, size int, token []byte, want ...string) []byte {
		t.Helper()
		response, err := store.Query(t.Context(), uri, &archiver.QueryVisibilityRequest{
			NamespaceID: "ns", Query: query, PageSize: size, NextPageToken: token,
		}, searchattribute.TestNameTypeMap())
		require.NoError(t, err)
		require.Len(t, response.Executions, len(want))
		for i, run := range want {
			require.Equal(t, run, response.Executions[i].Execution.RunId)
		}
		return response.NextPageToken
	}
	const query = "WorkflowType='sample' AND CloseTime='2023-11-15T0:00:00.999+02:00' AND SearchPrecision='Second'"
	if os.Getenv("READ_RUST") == "" {
		for name, token := range map[string][]byte{
			"all":    page("", 1, nil, "a"),
			"second": page(query, 1, nil, "b"),
		} {
			require.NotEmpty(t, token)
			require.NoError(t, os.WriteFile(filepath.Join(dir, name+".go"), token, 0600))
		}
		return
	}
	token, err := os.ReadFile(filepath.Join(dir, "all.rust"))
	require.NoError(t, err)
	require.NotEmpty(t, token)
	require.Empty(t, page("", 2, token, "d"))
	token, err = os.ReadFile(filepath.Join(dir, "second.rust"))
	require.NoError(t, err)
	require.NotEmpty(t, token)
	require.Empty(t, page(query, 1, token, "c"))
}

func checkWriterRetry(t *testing.T, store *visibilityArchiver, uri archiver.URI, dir string) {
	t.Helper()
	record := &archiverpb.VisibilityRecord{
		NamespaceId: "retry", Namespace: "fixture", WorkflowId: "wf/雪", WorkflowTypeName: "sample",
		StartTime: timestamppb.New(time.Unix(1699999999, 123456789)), CloseTime: timestamppb.New(time.Unix(1700000001, 987654321)),
		RunId: "go-first", HistoryLength: 42,
		SearchAttributes: map[string]string{"Zeta": "雪", "Alpha": "first"},
	}
	check := func(count int) {
		prefix := "archive/retry/visibility/"
		list, err := store.s3cli.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
			Bucket: aws.String("bucket"), Prefix: &prefix, MaxKeys: aws.Int32(20),
		})
		require.NoError(t, err)
		var keys []string
		for _, item := range list.Contents {
			if strings.HasSuffix(*item.Key, "/"+record.RunId) {
				keys = append(keys, *item.Key)
			}
		}
		require.Len(t, keys, count)
		for _, index := range createIndexesToArchive(record)[:count] {
			key := constructTimestampIndex(uri.Path(), record.NamespaceId, index.primaryIndex, index.primaryIndexValue, index.secondaryIndex, index.secondaryIndexTimestamp, record.RunId)
			require.Contains(t, keys, key)
			data, err := Download(t.Context(), store.s3cli, uri, key)
			require.NoError(t, err)
			got, err := decodeVisibilityRecord(data)
			require.NoError(t, err)
			require.True(t, proto.Equal(record, got), key)
			if strings.HasPrefix(record.RunId, "hash-") {
				head, err := store.s3cli.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String("bucket"), Key: &key})
				require.NoError(t, err)
				want, err := archiver.VisibilityArchivalRecordHash(record)
				require.NoError(t, err)
				require.Equal(t, want, head.Metadata[archiver.VisibilityArchivalRecordHashMetadataKey])
			}
		}
	}
	option := archiver.GetVisibilityArchivalRecordDeduplicationOption()
	puts := func(want string) {
		data, err := os.ReadFile(filepath.Join(dir, record.RunId+".puts"))
		require.NoError(t, err)
		require.Equal(t, want, string(data), record.RunId)
	}
	if os.Getenv("READ_RUST") == "" {
		record.RunId = "hash-go"
		require.Error(t, store.Archive(t.Context(), uri, record, option))
		check(2)
		puts("3")
		record.RunId = "go-first"
	} else {
		record.RunId = "hash-go"
		record.HistoryLength = 43
		check(4)
		require.NoError(t, store.Archive(t.Context(), uri, record, option))
		puts("9")
		record.RunId = "hash-rust"
		record.HistoryLength = 42
		check(2)
		puts("3")
		for _, length := range []int64{42, 43} {
			record.HistoryLength = length
			for range 2 {
				require.NoError(t, store.Archive(t.Context(), uri, record, option))
				check(4)
				if length == 42 {
					puts("5")
				} else {
					puts("9")
				}
			}
		}
		record.RunId = "go-first"
		record.HistoryLength = 42
	}
	if os.Getenv("READ_RUST") == "" {
		data, err := Encode(record)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "retry.json"), data, 0600))
		require.Error(t, store.Archive(t.Context(), uri, record))
		check(2)
		return
	}
	check(4)
	record.RunId = "rust-first"
	check(2)
	require.NoError(t, store.Archive(t.Context(), uri, record))
	require.NoError(t, store.Archive(t.Context(), uri, record))
	check(4)
}

func TestRustS3Concurrent(t *testing.T) {
	dir := os.Getenv("ARCHIVE_DIR")
	store := fixtureStore(t)
	uri, err := archiver.NewURI("s3://bucket/archive")
	require.NoError(t, err)
	data, err := os.ReadFile(filepath.Join(dir, "retry.json"))
	require.NoError(t, err)
	base, err := decodeVisibilityRecord(data)
	require.NoError(t, err)
	option := archiver.GetVisibilityArchivalRecordDeduplicationOption()
	for _, pair := range []string{"go", "mixed"} {
		for _, length := range []int64{42, 43} {
			base.RunId = fmt.Sprintf("race-%s-%d", pair, length)
			latest := proto.Clone(base).(*archiverpb.VisibilityRecord)
			latest.HistoryLength = length
			if pair == "go" {
				done := make(chan error, 1)
				go func() { done <- store.Archive(t.Context(), uri, latest, option) }()
				err = store.Archive(t.Context(), uri, base, option)
				require.NoError(t, <-done)
				require.NoError(t, err)
			} else {
				if length == 42 {
					require.NoError(t, os.WriteFile(filepath.Join(dir, "race-ready"), []byte("ready"), 0600))
				}
				require.NoError(t, store.Archive(t.Context(), uri, base, option))
			}
			check := func(repaired bool, count string) {
				t.Helper()
				puts, err := os.ReadFile(filepath.Join(dir, base.RunId+".puts"))
				require.NoError(t, err)
				require.Equal(t, count, string(puts), base.RunId)
				for _, idx := range createIndexesToArchive(base) {
					want := latest
					if !repaired && idx.secondaryIndex == secondaryIndexKeyCloseTimeout {
						want = base
					}
					key := constructTimestampIndex(uri.Path(), base.NamespaceId, idx.primaryIndex, idx.primaryIndexValue, idx.secondaryIndex, idx.secondaryIndexTimestamp, base.RunId)
					body, err := Download(t.Context(), store.s3cli, uri, key)
					require.NoError(t, err)
					got, err := decodeVisibilityRecord(body)
					require.NoError(t, err)
					require.True(t, proto.Equal(want, got), key)
					head, err := store.s3cli.HeadObject(t.Context(), &s3.HeadObjectInput{Bucket: aws.String("bucket"), Key: &key})
					require.NoError(t, err)
					hash, err := archiver.VisibilityArchivalRecordHash(want)
					require.NoError(t, err)
					require.Equal(t, hash, head.Metadata[archiver.VisibilityArchivalRecordHashMetadataKey], key)
				}
			}
			check(false, "8")
			if pair == "mixed" {
				require.NoError(t, os.WriteFile(filepath.Join(dir, base.RunId+".retry"), []byte("retry"), 0600))
				require.Eventually(t, func() bool {
					_, err := os.Stat(filepath.Join(dir, base.RunId+".done"))
					return err == nil
				}, 20*time.Second, 10*time.Millisecond)
			}
			count := "8"
			if length == 43 {
				count = "10"
			}
			if pair == "mixed" {
				check(true, count)
			}
			for range 2 {
				require.NoError(t, store.Archive(t.Context(), uri, latest, option))
				check(true, count)
			}
		}
	}
}

func checkHistoryParts(t *testing.T, client S3API, uri archiver.URI, dir string) {
	t.Helper()
	var batches []*historypb.History
	for id := int64(1); id <= 5; id++ {
		event := &historypb.HistoryEvent{EventId: id, Version: 10}
		if id < 5 {
			event.Attributes = &historypb.HistoryEvent_MarkerRecordedEventAttributes{
				MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{MarkerName: strings.Repeat("x", 1100000)},
			}
		}
		batches = append(batches, &historypb.History{Events: []*historypb.HistoryEvent{event}})
	}
	checkHistoryLayout(t, client, uri, dir, "parts", batches, []int{2, 2, 1}, "0,1,1,2")
	var edges []*historypb.History
	estimator := archiver.NewJSONSizeEstimator()
	for i, delta := range []int{-1, 0, 0, 1, targetHistoryBlobSize, 0} {
		event := &historypb.HistoryEvent{EventId: int64(i + 1), Version: 10}
		batch := &historypb.History{Events: []*historypb.HistoryEvent{event}}
		if i != 1 && i != 5 {
			marker := &historypb.MarkerRecordedEventAttributes{MarkerName: "x"}
			event.Attributes = &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: marker}
			base, err := estimator.EstimateSize(batch)
			require.NoError(t, err)
			marker.MarkerName = strings.Repeat("x", targetHistoryBlobSize+delta-base+1)
			size, err := estimator.EstimateSize(batch)
			require.NoError(t, err)
			require.Equal(t, targetHistoryBlobSize+delta, size)
		}
		edges = append(edges, batch)
	}
	checkHistoryLayout(t, client, uri, dir, "edges", edges, []int{2, 1, 1, 1, 1}, "0,1,2,3,4,4")
}

type fixtureProgress string

func (p fixtureProgress) HasProgress(context.Context) bool {
	_, err := os.Stat(string(p))
	return err == nil
}

func (p fixtureProgress) LoadProgress(_ context.Context, value any) error {
	data, err := os.ReadFile(string(p))
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func (p fixtureProgress) RecordProgress(_ context.Context, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return os.WriteFile(string(p), data, 0600)
}

func checkHistoryLayout(t *testing.T, client S3API, uri archiver.URI, dir, name string, batches []*historypb.History, layout []int, attemptsWant string) {
	t.Helper()
	var reads []int64
	manager := persistence.NewMockExecutionManager(gomock.NewController(t))
	manager.EXPECT().ReadHistoryBranchByBatch(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, req *persistence.ReadHistoryBranchRequest) (*persistence.ReadHistoryBranchByBatchResponse, error) {
			reads = append(reads, req.MinEventID)
			if req.MinEventID > int64(len(batches)) {
				return nil, serviceerror.NewNotFound("end")
			}
			return &persistence.ReadHistoryBranchByBatchResponse{History: batches[req.MinEventID-1:]}, nil
		}).AnyTimes()
	store := &historyArchiver{executionManager: manager, s3cli: client, logger: log.NewNoopLogger(), metricsHandler: metrics.NoopMetricsHandler}
	req := &archiver.ArchiveHistoryRequest{
		NamespaceID: "ns", Namespace: "fixture", WorkflowID: "parts/雪", RunID: "go-" + name,
		BranchToken: []byte("branch"), CloseFailoverVersion: 10, NextEventID: int64(len(batches) + 1),
	}
	read := &archiver.GetHistoryRequest{
		NamespaceID: req.NamespaceID, WorkflowID: req.WorkflowID, RunID: req.RunID,
		CloseFailoverVersion: &req.CloseFailoverVersion, PageSize: 1,
	}
	option := func(c *archiver.ArchiveFeatureCatalog) {
		c.ProgressManager = fixtureProgress(filepath.Join(dir, req.RunID+".progress"))
	}
	if os.Getenv("READ_RUST") == "" {
		data, err := Encode(&archiverpb.HistoryBlob{Body: batches})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name+".json"), data, 0600))
		if name == "edges" {
			// Model an earlier encoder reaching the target one byte sooner.
			for _, run := range []string{"shifted", "conflict"} {
				seed := *req
				seed.RunID = run
				iterator := archiver.NewHistoryIterator(&seed, manager, targetHistoryBlobSize-1)
				part, err := iterator.Next(t.Context())
				require.NoError(t, err)
				require.Len(t, part.Body, 1)
				if run == "conflict" {
					part = proto.Clone(part).(*archiverpb.HistoryBlob)
					part.Body[0].Events[0].TaskId = 99
				}
				encoded, err := Encode(part)
				require.NoError(t, err)
				key := constructHistoryKey(uri.Path(), seed.NamespaceID, seed.WorkflowID, run, 10, 0)
				require.NoError(t, Upload(t.Context(), client, uri, key, encoded))
			}
		}
		require.Error(t, store.Archive(t.Context(), uri, req, option))
		data, err = os.ReadFile(filepath.Join(dir, req.RunID+".progress"))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name+".interrupted"), data, 0600))
		page, err := store.Get(t.Context(), uri, read)
		require.NoError(t, err)
		require.Len(t, page.HistoryBatches, 2)
		require.NotEmpty(t, page.NextPageToken)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name+".go"), page.NextPageToken, 0600))
		return
	}
	for _, run := range []string{"go-" + name, "rust-" + name} {
		req.RunID, read.RunID = run, run
		reads = nil
		if run == "rust-"+name {
			data, err := os.ReadFile(filepath.Join(dir, run+".progress"))
			require.NoError(t, err)
			want, err := os.ReadFile(filepath.Join(dir, name+".interrupted"))
			require.NoError(t, err)
			require.Equal(t, want, data)
			require.NoError(t, store.Archive(t.Context(), uri, req, option))
			expected := []int64{3, 5, 6}
			if name == "edges" {
				expected = []int64{6, 7}
			}
			require.Equal(t, expected, reads)
		}
		reads = nil
		require.NoError(t, store.Archive(t.Context(), uri, req, option))
		require.Empty(t, reads)
		require.NoError(t, store.Archive(t.Context(), uri, req))
		attempts, err := os.ReadFile(filepath.Join(dir, run+".parts"))
		require.NoError(t, err)
		require.Equal(t, attemptsWant, string(attempts), run)
		iterator := archiver.NewHistoryIterator(req, manager, targetHistoryBlobSize)
		for i, count := range layout {
			want, err := iterator.Next(t.Context())
			require.NoError(t, err)
			require.Len(t, want.Body, count)
			key := constructHistoryKey(uri.Path(), req.NamespaceID, req.WorkflowID, run, 10, i)
			data, err := Download(t.Context(), client, uri, key)
			require.NoError(t, err)
			got := &archiverpb.HistoryBlob{}
			require.NoError(t, codec.NewJSONPBEncoder().Decode(data, got))
			require.True(t, proto.Equal(want, got), key)
		}
		require.False(t, iterator.HasNext())
		read.NextPageToken, err = os.ReadFile(filepath.Join(dir, name+".rust"))
		require.NoError(t, err)
		read.PageSize = len(batches) - 2
		page, err := store.Get(t.Context(), uri, read)
		require.NoError(t, err)
		require.Empty(t, page.NextPageToken)
		require.Len(t, page.HistoryBatches, len(batches)-2)
		for i, batch := range page.HistoryBatches {
			require.True(t, proto.Equal(batch, batches[i+2]))
		}
	}
}
