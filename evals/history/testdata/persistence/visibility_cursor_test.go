package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/namespace"
	persistencetests "go.temporal.io/server/common/persistence/persistence-tests"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/mysql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"google.golang.org/grpc/status"
)

// TestRustVisibilityCamelCursor runs with both PostgreSQL plugins, as their drivers bind times
// differently.
func TestRustVisibilityCamelCursor(t *testing.T) {
	db := selectedDatabase(t)
	if os.Getenv("RUST_STORE_DB") != "postgresql" {
		compareCursors(t, db)
		return
	}
	for _, plugin := range []string{postgresql.PluginName, postgresql.PluginNamePGX} {
		t.Run(plugin, func(t *testing.T) {
			s := compareCursors(t, rustDatabase{options: func() *persistencetests.TestBaseOptions {
				return persistencetests.GetPostgreSQLTestClusterOption(plugin, nil)
			}})
			if plugin == postgresql.PluginNamePGX {
				// TestRustVisibilityQueries has the other plugin.
				s.compareQueries(t)
			}
		})
	}
}

// compareQueries reads rows whose times had nanoseconds, written by both implementations.
func (s *rustVisibilitySuite) compareQueries(t *testing.T) {
	namespaceID := namespace.ID(uuid.NewString())
	start := time.Date(2026, 3, 1, 12, 0, 0, 123456789, time.UTC)
	s.writeRecords(t, s.goManager, namespaceID, "go", start)
	s.writeRecords(t, s.VisibilityMgr.(manager.AdminVisibilityManager), namespaceID, "rust", start.Add(time.Hour))
	for _, query := range visibilityQueries {
		t.Run("query/"+query, func(t *testing.T) { s.compare(t, namespaceID, query) })
	}
}

func compareCursors(t *testing.T, db rustDatabase) *rustVisibilitySuite {
	s := newRustVisibilitySuite(db, allRust)
	s.SetT(t)
	s.SetupSuite()
	t.Cleanup(s.TearDownSuite)
	s.ctx, s.cancel = context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(s.cancel)

	namespaceID := namespace.ID(uuid.NewString())
	for _, token := range []string{
		`{`, `{"RunID":`, `[`, ` `, `!`, `{bad}`, `{"RunID":!}`, `{}x`, `[]`, `"cursor"`, `123`, `true`,
		// Times that Go's parser rejects, at each of its steps.
		`{"StartTime":""}`,
		`{"StartTime":"20x5-03-01T09:00:00Z"}`,
		`{"StartTime":"2025-3-01T09:00:00Z"}`,
		`{"StartTime":"2025-13-01T09:00:00Z"}`,
		`{"StartTime":"2025-02-29T09:00:00Z"}`,
		`{"CloseTime":"2025-03-01 09:00:00Z"}`,
		`{"CloseTime":"2025-03-01T24:00:00Z"}`,
		`{"CloseTime":"2025-03-01T09:60:00Z"}`,
		`{"CloseTime":"2025-03-01T09:00:60Z"}`,
		`{"QueryTime":"2025-03-01T09:00:00"}`,
		`{"QueryTime":"2025-03-01T09:00:00.Z"}`,
		`{"QueryTime":"2025-03-01T09:00:00+0100"}`,
		`{"QueryTime":"2025-03-01T09:00:00*01:00"}`,
		`{"QueryTime":"2025-03-01T09:00:00+25:00"}`,
		`{"QueryTime":"2025-03-01T09:00:00+01:61"}`,
		`{"QueryTime":"2025-03-01T09:00:00Z\"\\\té"}`,
		// Values of other types, with the name as the client wrote it.
		`{"closeTime":5}`, `{"STARTTIME":true}`, `{"queryTime":{"a":[1]}}`, `{"RunID":-1.5e3}`, `{"runId":[{}]}`,
		// The first value that does not fit is reported, unless there is a syntax error.
		`{"RunID":1,"StartTime":"x"}`, `{"StartTime":"x","RunID":1}`, `{"StartTime":"x","RunID":!}`,
	} {
		t.Run("malformed/"+token, func(t *testing.T) {
			request := &manager.ListWorkflowExecutionsRequestV2{
				NamespaceID: namespaceID, PageSize: 1, NextPageToken: []byte(token),
			}
			_, want := s.goManager.ListWorkflowExecutions(s.ctx, request)
			_, got := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, request)
			require.Error(t, want)
			require.Error(t, got)
			require.Equal(t, status.Code(want), status.Code(got))
			require.EqualError(t, got, "Other: "+want.Error())
		})
	}
	start := time.Date(2025, 3, 1, 12, 0, 0, 123456000, time.UTC)
	s.writeRecords(t, s.goManager, namespaceID, "first", start)
	s.writeRecords(t, s.VisibilityMgr.(manager.AdminVisibilityManager), namespaceID, "second", start)
	for _, test := range []struct {
		query string
		rows  int
	}{
		{"", 10},
		{"KeywordList01 = 'ünï' and Bool01 = true", 4},
		{"Keyword01 is null or Int01 in (1000000007, 3000000021)", 6},
		{"Datetime01 > '2025-03-01T12:02:00Z' and Keyword01 starts_with 'key'", 6},
	} {
		t.Run(test.query, func(t *testing.T) {
			count := &manager.CountWorkflowExecutionsRequest{NamespaceID: namespaceID, Query: test.query}
			want, err := s.goManager.CountWorkflowExecutions(s.ctx, count)
			require.NoError(t, err)
			require.EqualValues(t, test.rows, want.Count)
			got, err := s.VisibilityMgr.CountWorkflowExecutions(s.ctx, count)
			require.NoError(t, err)
			require.Equal(t, want.Count, got.Count)
			s.compareCursorPages(t, namespaceID, test.query, test.rows)
		})
	}
	t.Run("times", func(t *testing.T) { s.compareCursorTimes(t, namespaceID) })
	t.Run("admin", func(t *testing.T) { s.compareAdminPages(t, start) })
	return s
}

// cursorPage describes the page after a token, or only the code of an error: each database driver has
// its own text.
func (s *rustVisibilitySuite) cursorPage(t *testing.T, m manager.VisibilityManager, namespaceID namespace.ID, token []byte) string {
	t.Helper()
	page, err := m.ListWorkflowExecutions(s.ctx, &manager.ListWorkflowExecutionsRequestV2{
		NamespaceID: namespaceID, PageSize: 3, NextPageToken: token,
	})
	if err != nil {
		return "error " + status.Code(err).String()
	}
	rows := make([]string, len(page.Executions))
	for i, execution := range page.Executions {
		rows[i] = execution.GetExecution().GetRunId()
	}
	return fmt.Sprintf("%v %s", rows, page.NextPageToken)
}

// compareCursorTimes continues after every row with other spellings of its times. The stores hand them
// to the database as they are, so an offset or digits after the microseconds can select other rows.
func (s *rustVisibilitySuite) compareCursorTimes(t *testing.T, namespaceID namespace.ID) {
	// Same instant, but another clock reading.
	in := func(offset time.Duration) func(time.Time) any {
		return func(at time.Time) any {
			if at.Year() == 9999 {
				// The close time of an open row. JSON cannot hold a later year.
				return at
			}
			return at.In(time.FixedZone("", int(offset.Seconds())))
		}
	}
	add := func(nanos time.Duration) func(time.Time) any {
		return func(at time.Time) any { return at.Add(nanos) }
	}
	// Same clock reading, but another instant.
	suffix := func(offset string) func(time.Time) any {
		return func(at time.Time) any { return strings.TrimSuffix(at.Format(time.RFC3339Nano), "Z") + offset }
	}
	constant := func(value any) func(time.Time) any {
		return func(time.Time) any { return value }
	}
	variants := []struct {
		name   string
		change func(time.Time) any
	}{
		{"offset +05:30", in(5*time.Hour + 30*time.Minute)},
		{"offset -08:00", in(-8 * time.Hour)},
		{"offset +00:00", suffix("+00:00")},
		{"offset +15:59", suffix("+15:59")},
		{"offset +16:00", suffix("+16:00")},
		{"offset -24:00", suffix("-24:00")},
		{"offset +23:60", suffix("+23:60")},
		{"nanoseconds 499", add(499)},
		{"nanoseconds 500", add(500)},
		{"nanoseconds 501", add(501)},
		{"nanoseconds 999", add(999)},
		{"nanoseconds -1", add(-1)},
		{"nanoseconds -500", add(-500)},
		{"nanoseconds -499", add(-499)},
		{"midnight", constant("2025-03-01T00:00:00Z")},
		{"zero", constant("0001-01-01T00:00:00Z")},
		{"before zero", constant("0000-12-31T23:59:59Z")},
		{"null", constant(nil)},
	}
	differs, fails := make(map[string]int), make(map[string]int)
	var token []byte
	for row := range 10 {
		page, err := s.goManager.ListWorkflowExecutions(s.ctx, &manager.ListWorkflowExecutionsRequestV2{
			NamespaceID: namespaceID, PageSize: 1, NextPageToken: token,
		})
		require.NoError(t, err)
		require.NotEmpty(t, page.NextPageToken)
		token = page.NextPageToken
		cursor, err := sqlplugin.DeserializeVisibilityPageToken(token)
		require.NoError(t, err)
		canonical := s.cursorPage(t, s.goManager, namespaceID, token)
		require.NotContains(t, canonical, "error")
		require.Equal(t, canonical, s.cursorPage(t, s.VisibilityMgr, namespaceID, token))
		for _, variant := range variants {
			for _, field := range []string{"CloseTime", "StartTime", "both"} {
				changed := map[string]any{
					"CloseTime": cursor.CloseTime, "StartTime": cursor.StartTime,
					"RunID": cursor.RunID, "QueryTime": cursor.QueryTime,
				}
				if field != "StartTime" {
					changed["CloseTime"] = variant.change(cursor.CloseTime)
				}
				if field != "CloseTime" {
					changed["StartTime"] = variant.change(cursor.StartTime)
				}
				data, err := json.Marshal(changed)
				require.NoError(t, err)
				want := s.cursorPage(t, s.goManager, namespaceID, data)
				got := s.cursorPage(t, s.VisibilityMgr, namespaceID, data)
				// Report every difference, since a run is expensive.
				if want != got {
					t.Errorf("row %d, %s of %s: %s\nwant: %s\n got: %s", row, variant.name, field, data, want, got)
				}
				if strings.HasPrefix(want, "error") {
					fails[variant.name]++
				} else if want != canonical {
					differs[variant.name]++
				}
			}
		}
	}
	// Go's store has the same name for both PostgreSQL plugins.
	cfg := s.DefaultTestCluster.Config()
	plugin := cfg.DataStores[cfg.VisibilityStore].SQL.PluginName
	t.Logf("%s: cursors that select another page than the canonical one: %v, that fail: %v", plugin, differs, fails)
	// Without these the comparison could not tell the ways to bind a time apart.
	require.Zero(t, differs["offset +00:00"]+fails["offset +00:00"])
	require.Zero(t, fails["offset +05:30"])
	if plugin == mysql.PluginName {
		require.Zero(t, differs["offset +05:30"], "MySQL compares instants")
	} else {
		require.NotZero(t, differs["offset +05:30"], "PostgreSQL and SQLite compare clock readings")
	}
	switch plugin {
	case postgresql.PluginName:
		require.Zero(t, differs["nanoseconds 500"]+differs["nanoseconds -1"], "the server rounds")
		require.NotZero(t, differs["nanoseconds 501"])
		require.NotZero(t, fails["offset +16:00"])
	case postgresql.PluginNamePGX:
		require.Zero(t, differs["nanoseconds 501"]+differs["nanoseconds 999"], "pgx truncates")
		require.NotZero(t, differs["nanoseconds -1"])
		require.Empty(t, fails, "pgx drops the offset")
	}
}

// compareAdminPages lists two namespaces with one cursor, and lets each side continue from the other's.
func (s *rustVisibilitySuite) compareAdminPages(t *testing.T, start time.Time) {
	rust := s.VisibilityMgr.(manager.AdminVisibilityManager)
	prefix := "admin" + uuid.NewString()[:8]
	name, first := s.registerTestNamespace()
	_, second := s.registerTestNamespace()
	s.writeRecords(t, s.goManager, first, prefix, start)
	s.writeRecords(t, rust, second, prefix, start)
	for _, test := range []struct {
		namespace string
		rows      int
	}{{"", 10}, {name.String(), 5}} {
		for _, size := range []int32{1, 2, 3, 5, 10, 11} {
			t.Run(fmt.Sprintf("%d rows by %d", test.rows, size), func(t *testing.T) {
				request := &adminservice.ListExecutionsRequest{
					Namespace: test.namespace, PageSize: size,
					Query: fmt.Sprintf("WorkflowId starts_with '%s'", prefix),
				}
				seen := make(map[string]bool)
				for page := 0; ; page++ {
					require.LessOrEqual(t, page, test.rows)
					want, err := s.goManager.AdminListExecutions(s.ctx, request)
					require.NoError(t, err)
					got, err := rust.AdminListExecutions(s.ctx, request)
					require.NoError(t, err)
					require.Len(t, got.Executions, len(want.Executions))
					for i := range want.Executions {
						requireSameMessage(t, want.Executions[i], got.Executions[i])
						require.False(t, seen[want.Executions[i].RunId])
						seen[want.Executions[i].RunId] = true
					}
					requireSamePageToken(t, page == 0, want.NextPageToken, got.NextPageToken)
					if len(want.NextPageToken) == 0 {
						break
					}
					request.NextPageToken = want.NextPageToken
					if page%2 == 0 {
						request.NextPageToken = got.NextPageToken
					}
				}
				require.Len(t, seen, test.rows)
			})
		}
	}
}

func (s *rustVisibilitySuite) compareCursorPages(t *testing.T, namespaceID namespace.ID, query string, rows int) {
	request := &manager.ListWorkflowExecutionsRequestV2{NamespaceID: namespaceID, PageSize: 1, Query: query}
	seen := make(map[string]bool)
	for page := 0; page <= rows; page++ {
		want, err := s.goManager.ListWorkflowExecutions(s.ctx, request)
		require.NoError(t, err)
		got, err := s.VisibilityMgr.ListWorkflowExecutions(s.ctx, request)
		require.NoError(t, err)
		requireSamePageToken(t, page == 0 || page == 3, want.NextPageToken, got.NextPageToken)
		if page == rows {
			require.Empty(t, want.Executions)
			require.Empty(t, got.Executions)
			require.Empty(t, want.NextPageToken)
			break
		}
		require.Len(t, want.Executions, 1)
		require.Len(t, got.Executions, 1)
		requireSameMessage(t, want.Executions[0], got.Executions[0])
		runID := want.Executions[0].GetExecution().GetRunId()
		require.False(t, seen[runID])
		seen[runID] = true
		require.NotEmpty(t, want.NextPageToken)
		token := string(want.NextPageToken)
		// Only timestamp fractions contain dots in these UUID-keyed fixtures.
		// Exercise both open and closed rows, including equal start times.
		token = strings.ReplaceAll(token, ".", ",")
		switch page {
		case 0:
			token = strings.NewReplacer(
				`"CloseTime"`, `"closeTime"`, `"StartTime"`, `"startTime"`,
				`"RunID"`, `"runId"`, `"QueryTime"`, `"queryTime"`,
			).Replace(token)
			token = strings.TrimSuffix(token, "}") + `,"queryTime":"2025-03-01T9:00:00,123456789Z"}`
		case 1:
			token = strings.NewReplacer(
				`"CloseTime"`, `"cLoſEtImE"`, `"StartTime"`, `"STARTTIME"`,
				`"RunID"`, `"RuNiD"`, `"QueryTime"`, `"qUeRyTiMe"`,
			).Replace(token)
		case 2:
			token = strings.TrimSuffix(token, "}") + `,"QUERYTIME":null}`
		default:
			token = `{"RunID":"wrong","runID":"also wrong","CloseTime":"2000-01-01T00:00:00Z",` +
				`"starttime":"2000-01-01T00:00:00Z","QueryTime":"2000-01-01T00:00:00Z",` +
				strings.Trim(token, "{}") + `,"runid":null,"StartTime":null,"CloseTime":null,"other":[{}]}`
		}
		request.NextPageToken = []byte(token)
	}
}
