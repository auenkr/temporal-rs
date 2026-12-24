package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/payload"
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"google.golang.org/protobuf/proto"
)

// rustVisibilityManager is the Rust visibility manager behind Go's interface. The CHASM methods are
// not routed: they need a registry with components.
type rustVisibilityManager struct {
	manager.AdminVisibilityManager
	m rustManager[manager.AdminVisibilityManager]
}

func newRustVisibilityManager(server *rustServer, goManager manager.AdminVisibilityManager) *rustVisibilityManager {
	m := rustManager[manager.AdminVisibilityManager]{server, "VisibilityManager", goManager, serialization.NewSerializer()}
	s := &rustVisibilityManager{m: m}
	if server.routing != allRust {
		s.AdminVisibilityManager = goManager
	}
	return s
}

func (s *rustVisibilityManager) Close() {
	s.m.stop()
	s.m.goManager.Close()
}

func (s *rustVisibilityManager) RecordWorkflowExecutionStarted(ctx context.Context, request *manager.RecordWorkflowExecutionStartedRequest) error {
	return routedError(ctx, s.m, "RecordWorkflowExecutionStarted", request, manager.AdminVisibilityManager.RecordWorkflowExecutionStarted)
}

func (s *rustVisibilityManager) RecordWorkflowExecutionClosed(ctx context.Context, request *manager.RecordWorkflowExecutionClosedRequest) error {
	return routedError(ctx, s.m, "RecordWorkflowExecutionClosed", request, manager.AdminVisibilityManager.RecordWorkflowExecutionClosed)
}

func (s *rustVisibilityManager) UpsertWorkflowExecution(ctx context.Context, request *manager.UpsertWorkflowExecutionRequest) error {
	return routedError(ctx, s.m, "UpsertWorkflowExecution", request, manager.AdminVisibilityManager.UpsertWorkflowExecution)
}

func (s *rustVisibilityManager) DeleteWorkflowExecution(ctx context.Context, request *manager.VisibilityDeleteWorkflowExecutionRequest) error {
	return routedError(ctx, s.m, "DeleteWorkflowExecution", request, manager.AdminVisibilityManager.DeleteWorkflowExecution)
}

func (s *rustVisibilityManager) ListWorkflowExecutions(ctx context.Context, request *manager.ListWorkflowExecutionsRequestV2) (*manager.ListWorkflowExecutionsResponse, error) {
	return routed(ctx, s.m, "ListWorkflowExecutions", request, manager.AdminVisibilityManager.ListWorkflowExecutions)
}

func (s *rustVisibilityManager) CountWorkflowExecutions(ctx context.Context, request *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
	response, err := routed(ctx, s.m, "CountWorkflowExecutions", request, manager.AdminVisibilityManager.CountWorkflowExecutions)
	if response != nil {
		clearMessageState(reflect.ValueOf(response.Groups))
	}
	return response, err
}

func (s *rustVisibilityManager) GetWorkflowExecution(ctx context.Context, request *manager.GetWorkflowExecutionRequest) (*manager.GetWorkflowExecutionResponse, error) {
	return routed(ctx, s.m, "GetWorkflowExecution", request, manager.AdminVisibilityManager.GetWorkflowExecution)
}

func (s *rustVisibilityManager) AddSearchAttributes(ctx context.Context, request *manager.AddSearchAttributesRequest) error {
	return routedError(ctx, s.m, "AddSearchAttributes", request, manager.AdminVisibilityManager.AddSearchAttributes)
}

func (s *rustVisibilityManager) AdminListExecutions(ctx context.Context, request *adminservice.ListExecutionsRequest) (*adminservice.ListExecutionsResponse, error) {
	return routed(ctx, s.m, "AdminListExecutions", request, manager.AdminVisibilityManager.AdminListExecutions)
}

func (s *rustVisibilityManager) AdminCountExecutions(ctx context.Context, request *adminservice.CountExecutionsRequest) (*adminservice.CountExecutionsResponse, error) {
	response, err := routed(ctx, s.m, "AdminCountExecutions", request, manager.AdminVisibilityManager.AdminCountExecutions)
	if response != nil {
		clearMessageState(reflect.ValueOf(response.Groups))
	}
	return response, err
}

// clearMessageState replaces the messages in a list with copies that were never encoded. The suite
// compares the groups with reflect.DeepEqual, which also looks at the internal state.
func clearMessageState(list reflect.Value) {
	for i := range list.Len() {
		message := list.Index(i)
		if message.Kind() != reflect.Pointer || message.IsNil() {
			return
		}
		fresh := reflect.New(message.Type().Elem())
		for j := range fresh.Elem().NumField() {
			if !fresh.Elem().Type().Field(j).IsExported() {
				continue
			}
			value := message.Elem().Field(j)
			if value.Kind() == reflect.Slice {
				clearMessageState(value)
			}
			fresh.Elem().Field(j).Set(value)
		}
		message.Set(fresh)
	}
}

// rustVisibilitySuite is Go's suite with the manager replaced.
type rustVisibilitySuite struct {
	VisibilityPersistenceSuite
	routing       routing
	elasticsearch bool
	// goManager is the one that the suite made.
	goManager manager.AdminVisibilityManager
}

func newRustVisibilitySuite(t *testing.T, routing routing) *rustVisibilitySuite {
	s := &rustVisibilitySuite{routing: routing}
	switch os.Getenv("RUST_STORE_DB") {
	case "elasticsearch", "elasticsearch8", "opensearch2":
		s.TestBase = persistencetests.NewTestBaseWithEs(persistencetests.GetEsTestClusterOption())
	default:
		s.TestBase = persistencetests.NewTestBaseWithSQL(selectedDatabase(t).options())
	}
	return s
}

func (s *rustVisibilitySuite) SetupSuite() {
	s.VisibilityPersistenceSuite.SetupSuite()
	cfg := s.DefaultTestCluster.Config()
	store := cfg.DataStores[cfg.VisibilityStore]
	var rustConfig any = store.SQL
	if es := store.Elasticsearch; es != nil {
		s.elasticsearch = true
		rustConfig = map[string]any{"Elasticsearch": map[string]string{
			"URL": es.URL.String(), "Version": es.Version, "Index": es.GetVisibilityIndex(),
		}}
	}
	server, err := startRustServer(rustConfig, rustTestCluster, s.routing)
	require.NoError(s.T(), err)
	s.goManager = s.VisibilityMgr.(manager.AdminVisibilityManager)
	s.VisibilityMgr = newRustVisibilityManager(server, s.goManager)
}

// TestRustVisibility runs Go's visibility suite with each routing.
func TestRustVisibility(t *testing.T) {
	for _, routing := range routings {
		t.Run(string(routing), func(t *testing.T) {
			suite.Run(t, newRustVisibilitySuite(t, routing))
		})
	}
}

// TestRustVisibilityQueries has records with all fields, written by both implementations, and checks
// that both give the same answers and errors.
func TestRustVisibilityQueries(t *testing.T) {
	s := newRustVisibilitySuite(t, allRust)
	// Only the set-up of the suite is needed, not its tests.
	s.SetT(t)
	s.SetupSuite()
	defer s.TearDownSuite()
	s.ctx, s.cancel = context.WithTimeout(context.Background(), 5*time.Minute)
	defer s.cancel()

	namespaceID := namespace.ID(uuid.NewString())
	writers := map[string]manager.AdminVisibilityManager{
		"go":   s.goManager,
		"rust": s.VisibilityMgr.(manager.AdminVisibilityManager),
	}
	s.addSearchAttributes(t, writers)
	start := time.Date(2026, 3, 1, 12, 0, 0, 123456789, time.UTC)
	for _, name := range []string{"go", "rust"} {
		s.writeRecords(t, writers[name], namespaceID, name, start)
		start = start.Add(time.Hour)
	}
	s.waitForCount(t, namespaceID, 10)
	for _, query := range visibilityQueries {
		t.Run(query, func(t *testing.T) { s.compare(t, namespaceID, query) })
	}
	t.Run("union", func(t *testing.T) {
		// Go has a nil pointer panic here, which it reports as an internal error.
		_, err := s.VisibilityMgr.CountWorkflowExecutions(s.ctx, &manager.CountWorkflowExecutionsRequest{
			NamespaceID: namespaceID,
			Query:       "WorkflowId = 'go-1' union select 1",
		})
		var invalid *serviceerror.InvalidArgument
		require.ErrorAs(t, err, &invalid)
	})
	s.checkDeletes(t, writers, namespaceID)
}

// addSearchAttributes makes the fields of the test searchable. The index of the test does not have
// them, SQL databases do.
func (s *rustVisibilitySuite) addSearchAttributes(t *testing.T, writers map[string]manager.AdminVisibilityManager) {
	add := func(writer string, attributes map[string]enumspb.IndexedValueType) error {
		return writers[writer].AddSearchAttributes(s.ctx, &manager.AddSearchAttributesRequest{SearchAttributes: attributes})
	}
	if !s.elasticsearch {
		requireSameError(t, add("go", nil), add("rust", map[string]enumspb.IndexedValueType{}))
		return
	}
	require.NoError(t, add("go", map[string]enumspb.IndexedValueType{
		"Bool01": enumspb.INDEXED_VALUE_TYPE_BOOL,
	}))
	all := map[string]enumspb.IndexedValueType{
		"Bool01":        enumspb.INDEXED_VALUE_TYPE_BOOL,
		"Int01":         enumspb.INDEXED_VALUE_TYPE_INT,
		"Double01":      enumspb.INDEXED_VALUE_TYPE_DOUBLE,
		"Datetime01":    enumspb.INDEXED_VALUE_TYPE_DATETIME,
		"Keyword01":     enumspb.INDEXED_VALUE_TYPE_KEYWORD,
		"Text01":        enumspb.INDEXED_VALUE_TYPE_TEXT,
		"KeywordList01": enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST,
	}
	require.NoError(t, add("rust", all))
	// It would fail if Rust had used different types.
	require.NoError(t, add("go", all))
}

// waitForCount waits until Elasticsearch finds the latest writes.
func (s *rustVisibilitySuite) waitForCount(t *testing.T, namespaceID namespace.ID, count int64) {
	require.Eventually(t, func() bool {
		found, err := s.goManager.CountWorkflowExecutions(s.ctx, &manager.CountWorkflowExecutionsRequest{NamespaceID: namespaceID})
		return err == nil && found.Count == count
	}, 30*time.Second, 200*time.Millisecond)
}

func allAttributes(i int, start time.Time) *commonpb.SearchAttributes {
	return &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
		"Bool01":        sadefs.MustEncodeValue(i%2 == 0, enumspb.INDEXED_VALUE_TYPE_BOOL),
		"Int01":         sadefs.MustEncodeValue(int64(i)*1_000_000_007, enumspb.INDEXED_VALUE_TYPE_INT),
		"Double01":      sadefs.MustEncodeValue(float64(i)+0.1, enumspb.INDEXED_VALUE_TYPE_DOUBLE),
		"Datetime01":    sadefs.MustEncodeValue(start.Add(time.Duration(i)*time.Minute), enumspb.INDEXED_VALUE_TYPE_DATETIME),
		"Keyword01":     sadefs.MustEncodeValue(fmt.Sprintf("key %d's <&>", i), enumspb.INDEXED_VALUE_TYPE_KEYWORD),
		"Text01":        sadefs.MustEncodeValue(fmt.Sprintf("quick brown fox number%d", i), enumspb.INDEXED_VALUE_TYPE_TEXT),
		"KeywordList01": sadefs.MustEncodeValue([]string{"all", fmt.Sprintf("list-%d", i), "ünï"}, enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST),
		sadefs.BuildIds: sadefs.MustEncodeValue([]string{"unversioned", fmt.Sprintf("build:%d", i)}, enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST),
	}}
}

// writeRecords leaves two running and three closed workflows. Every one was started, updated and then
// hit by an update that is older than the row.
func (s *rustVisibilitySuite) writeRecords(
	t *testing.T,
	writer manager.AdminVisibilityManager,
	namespaceID namespace.ID,
	prefix string,
	start time.Time,
) {
	statuses := []enumspb.WorkflowExecutionStatus{
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
		enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
		enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
	}
	for i, status := range statuses {
		started := start.Add(time.Duration(i) * time.Second)
		base := &manager.VisibilityRequestBase{
			NamespaceID: namespaceID,
			Execution: &commonpb.WorkflowExecution{
				WorkflowId: fmt.Sprintf("%s-%d", prefix, i),
				RunId:      uuid.NewString(),
			},
			WorkflowTypeName: fmt.Sprintf("type_%d%%", i%2),
			StartTime:        started,
			ExecutionTime:    started.Add(time.Second),
			Status:           enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			TaskID:           10,
			TaskQueue:        "queue",
			Memo:             &commonpb.Memo{Fields: map[string]*commonpb.Payload{"memo": payload.EncodeString("before")}},
		}
		require.NoError(t, writer.RecordWorkflowExecutionStarted(s.ctx, &manager.RecordWorkflowExecutionStartedRequest{VisibilityRequestBase: base}))

		updated := *base
		updated.TaskID = 20
		updated.Memo = &commonpb.Memo{Fields: map[string]*commonpb.Payload{"memo": payload.EncodeString("after")}}
		if i > 0 {
			updated.SearchAttributes = allAttributes(i, started)
			updated.ParentExecution = &commonpb.WorkflowExecution{WorkflowId: "parent", RunId: uuid.NewString()}
			updated.RootExecution = &commonpb.WorkflowExecution{WorkflowId: "root", RunId: uuid.NewString()}
		}
		require.NoError(t, writer.UpsertWorkflowExecution(s.ctx, &manager.UpsertWorkflowExecutionRequest{VisibilityRequestBase: &updated}))
		if status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			closed := updated
			closed.TaskID = 30
			closed.Status = status
			require.NoError(t, writer.RecordWorkflowExecutionClosed(s.ctx, &manager.RecordWorkflowExecutionClosedRequest{
				VisibilityRequestBase: &closed,
				CloseTime:             started.Add(time.Duration(i) * time.Minute),
				ExecutionDuration:     time.Duration(i)*time.Minute + 5*time.Nanosecond,
				HistoryLength:         int64(i) * 7,
				HistorySizeBytes:      int64(i) * 1000,
				StateTransitionCount:  int64(i) * 3,
			}))
		}
		stale := updated
		stale.TaskID = 15
		stale.WorkflowTypeName = "stale"
		require.NoError(t, writer.UpsertWorkflowExecution(s.ctx, &manager.UpsertWorkflowExecutionRequest{VisibilityRequestBase: &stale}))

		get := &manager.GetWorkflowExecutionRequest{NamespaceID: namespaceID, WorkflowID: base.Execution.WorkflowId, RunID: base.Execution.RunId}
		want, err := s.goManager.GetWorkflowExecution(s.ctx, get)
		require.NoError(t, err)
		require.Equal(t, base.WorkflowTypeName, want.Execution.Type.Name)
		require.Equal(t, status, want.Execution.Status)
		got, err := s.VisibilityMgr.GetWorkflowExecution(s.ctx, get)
		require.NoError(t, err)
		requireSameMessage(t, want.Execution, got.Execution)
	}
}

// compare asks both implementations and wants the same answers, or the same errors.
func (s *rustVisibilitySuite) compare(t *testing.T, namespaceID namespace.ID, query string) {
	var pages []byte
	for page := 0; ; page++ {
		list := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: namespaceID, PageSize: 3, Query: query, NextPageToken: pages}
		want, wantErr := s.goManager.ListWorkflowExecutions(s.ctx, list)
		got, gotErr := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, list)
		requireSameError(t, wantErr, gotErr)
		if wantErr != nil {
			t.Logf("list fails: %v", wantErr)
			break
		}
		require.Len(t, got.Executions, len(want.Executions))
		for i := range want.Executions {
			requireSameMessage(t, want.Executions[i], got.Executions[i])
		}
		requireSamePageToken(t, page == 0, want.NextPageToken, got.NextPageToken)
		if len(want.NextPageToken) == 0 {
			t.Logf("%d records", 3*page+len(want.Executions))
			break
		}
		// Each side reads tokens of the other.
		pages = want.NextPageToken
		if page%2 == 0 {
			pages = got.NextPageToken
		}
	}

	count := &manager.CountWorkflowExecutionsRequest{NamespaceID: namespaceID, Query: query}
	want, wantErr := s.goManager.CountWorkflowExecutions(s.ctx, count)
	got, gotErr := s.VisibilityMgr.CountWorkflowExecutions(s.ctx, count)
	requireSameError(t, wantErr, gotErr)
	if wantErr != nil {
		t.Logf("count fails: %v", wantErr)
		return
	}
	require.Equal(t, want.Count, got.Count)
	require.Equal(t, sortedMessages(t, want.Groups), sortedMessages(t, got.Groups))
}

// requireSamePageToken compares two tokens. On the first page each side sets the query time to its
// own clock; later pages must keep it.
func requireSamePageToken(t *testing.T, first bool, want, got []byte) {
	t.Helper()
	if len(want) == 0 || !first {
		require.Equal(t, string(want), string(got))
		return
	}
	// Tokens of SQL and Elasticsearch have different fields apart from this one.
	split := func(token []byte) (time.Time, map[string]json.RawMessage) {
		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(token, &fields))
		var queryTime time.Time
		require.NoError(t, json.Unmarshal(fields["QueryTime"], &queryTime))
		delete(fields, "QueryTime")
		return queryTime, fields
	}
	wantTime, wantFields := split(want)
	gotTime, gotFields := split(got)
	require.WithinDuration(t, wantTime, gotTime, time.Minute)
	require.Equal(t, wantFields, gotFields)
}

func requireSameError(t *testing.T, want, got error) {
	t.Helper()
	if want == nil {
		require.NoError(t, got)
		return
	}
	require.Error(t, got, "Go fails with %v", want)
	require.IsType(t, want, got)
	require.Equal(t, want.Error(), got.Error())
}

// sortedMessages is for lists that the database returns in any order.
func sortedMessages[T proto.Message](t *testing.T, messages []T) []string {
	result := make([]string, len(messages))
	for i, message := range messages {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(message)
		require.NoError(t, err)
		result[i] = string(data)
	}
	slices.Sort(result)
	return result
}

// checkDeletes deletes the records of each implementation with the other one.
func (s *rustVisibilitySuite) checkDeletes(t *testing.T, writers map[string]manager.AdminVisibilityManager, namespaceID namespace.ID) {
	all, err := s.goManager.ListWorkflowExecutions(s.ctx, &manager.ListWorkflowExecutionsRequestV2{NamespaceID: namespaceID, PageSize: 100})
	require.NoError(t, err)
	require.Len(t, all.Executions, 10)
	for _, execution := range all.Executions {
		id := execution.Execution
		deleter := writers["go"]
		if strings.HasPrefix(id.WorkflowId, "go-") {
			deleter = writers["rust"]
		}
		require.NoError(t, deleter.DeleteWorkflowExecution(s.ctx, &manager.VisibilityDeleteWorkflowExecutionRequest{
			NamespaceID: namespaceID, WorkflowID: id.WorkflowId, RunID: id.RunId, TaskID: 40,
		}))
		get := &manager.GetWorkflowExecutionRequest{NamespaceID: namespaceID, WorkflowID: id.WorkflowId, RunID: id.RunId}
		_, goErr := s.goManager.GetWorkflowExecution(s.ctx, get)
		require.Error(t, goErr)
		_, rustErr := s.VisibilityMgr.GetWorkflowExecution(s.ctx, get)
		requireSameError(t, goErr, rustErr)
	}
	s.waitForCount(t, namespaceID, 0)
	// The attributes are in tables of their own.
	s.compare(t, namespaceID, "Keyword01 IS NOT NULL")
	s.compare(t, namespaceID, "")
}

var visibilityQueries = []string{
	"",
	"   ",
	// System fields.
	"WorkflowId = 'go-1'",
	"WorkflowId != 'go-1'",
	"WorkflowId > 'go-3'",
	"WorkflowId in ('go-1', 'rust-2', 'none')",
	"WorkflowId not in ('go-1', 'rust-2')",
	"WorkflowId starts_with 'go'",
	"WorkflowId not starts_with 'go'",
	"WorkflowType = 'type_1%'",
	"WorkflowType starts_with 'type_1%'",
	"WorkflowType starts_with 'type%'",
	"WorkflowType = 'TYPE_1%'",
	"RunId = 'none'",
	"TaskQueue = 'queue'",
	"ExecutionStatus = 'Running'",
	"ExecutionStatus = 'running'",
	"ExecutionStatus = 1",
	"ExecutionStatus = 'Unknown'",
	"ExecutionStatus = 77",
	"ExecutionStatus != 'Completed'",
	"ExecutionStatus in ('Running', 'Failed')",
	"ExecutionStatus > 'Running'",
	"ExecutionStatus is null",
	"StartTime > '2026-03-01T12:30:00Z'",
	"StartTime > '2026-03-01T14:30:00+02:00'",
	"StartTime = '2026-03-01T12:00:01.123456Z'",
	"StartTime = '2026-03-01T12:00:01.123456789Z'",
	"StartTime between '2026-03-01T12:00:00Z' and '2026-03-01T12:00:03Z'",
	"StartTime not between '2026-03-01T12:00:00Z' and '2026-03-01T12:00:03Z'",
	"StartTime > 1772366400000000000",
	"StartTime > 'yesterday'",
	"StartTime > '2026-03-01'",
	"WorkflowId = 'go-1' and StartTime < now()",
	"WorkflowId = 'go-1' and StartTime < NOW() - '1h'",
	"WorkflowId = 'go-1' and StartTime > NOW() - 3600000000000",
	"WorkflowId = 'go-1' and StartTime between NOW() - '10000d' and NOW() + '1d'",
	"StartTime > NOW() - 'x'",
	"StartTime > NOW() * '1h'",
	"StartTime > NOW() - NOW()",
	"StartTime > '1h' + NOW()",
	"StartTime > now(1)",
	"StartTime > today()",
	"WorkflowId = now()",
	"HistoryLength = 1 + 1",
	"HistoryLength = -1",
	"HistoryLength = +7",
	"WorkflowId = -'x'",
	"CloseTime is null",
	"CloseTime is not null",
	"CloseTime < '2026-03-01T12:04:00Z'",
	"ExecutionTime >= '2026-03-01T13:00:03.123Z'",
	"ExecutionDuration > '2m'",
	"ExecutionDuration > '00:02:30'",
	"ExecutionDuration = 120000000005",
	"ExecutionDuration > '1d'",
	"ExecutionDuration > '2 minutes'",
	"HistoryLength > 14",
	"HistoryLength > 14.5",
	"HistoryLength > '14'",
	"HistoryLength between 14 and 21",
	"HistorySizeBytes = 3000",
	"StateTransitionCount in (6, 9)",
	"ParentWorkflowId = 'parent'",
	"ParentWorkflowId is null",
	"RootWorkflowId = 'root'",
	"BuildIds = 'unversioned'",
	"BuildIds in ('build:1', 'build:2')",
	"TemporalNamespaceDivision = 'other'",
	"TemporalNamespaceDivision is null",
	"TemporalNamespaceDivision is not null",
	// Custom attributes.
	"Bool01 = true",
	"Bool01 != true",
	"Bool01 = 'true'",
	"Bool01 = 1",
	"Bool01 > false",
	"Int01 = 1000000007",
	"Int01 > 2000000000",
	"Int01 in (1000000007, 2000000014)",
	"Int01 = 'one'",
	"Int01 = 1.5",
	"Int01 = -1",
	"Int01 = 9223372036854775807",
	"Int01 = 9223372036854775808",
	"Double01 = 1.1",
	"Double01 > 2",
	"Double01 between 1.1 and 3.1",
	"Double01 = 1e0",
	"Datetime01 > '2026-03-01T12:02:00Z'",
	"Datetime01 = '2026-03-01T12:01:01.123456Z'",
	"Keyword01 = 'key 1''s <&>'",
	`Keyword01 = "key 1's <&>"`,
	`Keyword01 = 'key 1\'s <&>'`,
	"Keyword01 starts_with 'key 1'",
	"Keyword01 is null",
	"Keyword01 like 'key%'",
	"Keyword01 = ''",
	"Keyword01 = 1",
	"Keyword01 = null",
	"`Keyword01` = 'x'",
	"Text01 = 'fox'",
	"Text01 = 'FOX'",
	"Text01 = 'number1 number2'",
	"Text01 != 'number1'",
	"Text01 = ''",
	"Text01 in ('fox')",
	"Text01 > 'fox'",
	"Text01 is not null",
	"KeywordList01 = 'all'",
	"KeywordList01 = 'ünï'",
	"KeywordList01 = 'ALL'",
	"KeywordList01 != 'list-1'",
	"KeywordList01 in ('list-1', 'list-3')",
	"KeywordList01 not in ('list-1', 'list-3')",
	"KeywordList01 is null",
	"KeywordList01 > 'all'",
	"KeywordList01 starts_with 'li'",
	// Boolean expressions.
	"WorkflowId = 'go-1' or WorkflowId = 'rust-1'",
	"(WorkflowId = 'go-1' or WorkflowId = 'go-2') and ExecutionStatus = 'Running'",
	"WorkflowId = 'go-1' or WorkflowId = 'go-2' and ExecutionStatus = 'Running'",
	"not WorkflowId = 'go-1'",
	"not (WorkflowId = 'go-1' or Int01 is null)",
	// Order and groups.
	"order by StartTime",
	"WorkflowId = 'go-1' order by StartTime desc",
	"group by ExecutionStatus",
	"WorkflowType = 'type_1%' group by ExecutionStatus",
	"group by WorkflowType",
	"group by Keyword01",
	"group by Int01",
	"group by KeywordList01",
	"group by TemporalNamespaceDivision",
	"group by ExecutionStatus, WorkflowType",
	"group by ExecutionStatus order by ExecutionStatus",
	// Mistakes.
	"Unknown = 1",
	"WorkflowId",
	"WorkflowId =",
	"= 'go-1'",
	"WorkflowId = go",
	"WorkflowId = WorkflowType",
	"'go-1' = WorkflowId",
	"WorkflowId = 'go-1",
	"WorkflowId = 'go-1';",
	"WorkflowId = 'go-1' limit 1",
	"WorkflowId = 'go-1' limit 1 offset 2",
	"WorkflowId <=> 'go-1'",
	"WorkflowId regexp 'go'",
	"WorkflowId is true",
	"WorkflowId in ()",
	"WorkflowId in 'go-1'",
	"WorkflowId between 'go-1' and 'go-3'",
	"lower(WorkflowId) = 'go-1'",
	"HistoryLength + 1 = 8",
	"1 = 1",
	"exists (select 1)",
	"WorkflowId = 'go-1' having 1 = 1",
	"Memo = 'after'",
	"NamespaceId = 'x'",
	"VisibilityTaskKey = 'x'",
	"TemporalKeyword01 = 'x'",
	"ScheduleId = 'x'",
}
