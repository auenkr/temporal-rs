// check-canary-sql reconciles a stopped SDK canary arm with disposable PostgreSQL.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	api "go.temporal.io/api/workflowservice/v1"
	server "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type run struct {
	Workflow, Kind string
	Status         enum.WorkflowExecutionStatus
	Events         []*history.HistoryEvent
}

type ledger struct {
	Namespace string
	Runs      map[string]run
}

func read(dir, name string, dst any) error {
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return err
	}
	if msg, ok := dst.(proto.Message); ok {
		return protojson.Unmarshal(b, msg)
	}
	return json.Unmarshal(b, dst)
}

func expectedRoots() int {
	if os.Getenv("CANARY_SOAK") == "true" {
		return 120
	}
	return 3
}

func load(dir string) (*ledger, error) {
	var peers map[string]struct{ Namespace string }
	if err := read(dir, "before.json", &peers); err != nil {
		return nil, err
	}
	l := &ledger{peers["frontend"].Namespace, make(map[string]run)}
	if !regexp.MustCompile("^evals-canary-[a-zA-Z0-9-]+$").MatchString(l.Namespace) {
		return nil, fmt.Errorf("invalid canary namespace")
	}
	var plan []string
	if err := read(dir, "plan.json", &plan); err != nil {
		return nil, err
	}
	results, err := filepath.Glob(filepath.Join(dir, "*.result"))
	if err != nil || len(plan) != expectedRoots() || len(results) != expectedRoots() {
		return nil, fmt.Errorf("incomplete plan or results")
	}
	for i, root := range plan {
		if root != fmt.Sprintf("canary-%02d", i+1) {
			return nil, fmt.Errorf("unexpected workflow plan")
		}
		var row []string
		if err := read(dir, root+".result", &row); err != nil {
			return nil, err
		}
		if len(row) != 6 || row[0] != root || row[4] != "waiting/"+root || row[5] != root+"/attempt-2/child/continued" {
			return nil, fmt.Errorf("bad result %s", root)
		}
		for index, id := range row[1:4] {
			parsed, err := uuid.Parse(id)
			if err != nil || parsed.String() != id || parsed == uuid.Nil || l.Runs[id].Workflow != "" {
				return nil, fmt.Errorf("invalid or reused run %s", id)
			}
			r := run{Workflow: root, Kind: "Root", Status: enum.WORKFLOW_EXECUTION_STATUS_COMPLETED}
			if index == 0 {
				r.Status = enum.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW
			}
			if index == 1 {
				r.Workflow += "-child"
				r.Kind = "Child"
			}
			var h history.History
			if err := read(dir, id+".json", &h); err != nil {
				return nil, err
			}
			r.Events = h.Events
			if len(h.Events) < 2 {
				return nil, fmt.Errorf("short history %s", id)
			}
			start := h.Events[0].GetWorkflowExecutionStartedEventAttributes()
			last := h.Events[len(h.Events)-1]
			if start.GetWorkflowType().GetName() != r.Kind || start.GetTaskQueue().GetName() != "sdk-canary" ||
				(index == 0 && last.GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId() != row[3]) ||
				(index != 0 && last.GetWorkflowExecutionCompletedEventAttributes() == nil) ||
				(index == 1 && start.GetParentWorkflowExecution().GetRunId() != row[1]) ||
				(index == 2 && start.GetContinuedExecutionRunId() != row[1]) {
				return nil, fmt.Errorf("history links %s", id)
			}
			l.Runs[id] = r
		}
	}
	var page api.ListWorkflowExecutionsResponse
	if err := read(dir, "visibility.json", &page); err != nil {
		return nil, err
	}
	if len(page.NextPageToken) > 0 || len(page.Executions) != len(l.Runs) {
		return nil, fmt.Errorf("incomplete SDK visibility")
	}
	seen := map[string]bool{}
	for _, v := range page.Executions {
		id := v.GetExecution().GetRunId()
		r, ok := l.Runs[id]
		if !ok || seen[id] || v.GetExecution().GetWorkflowId() != r.Workflow || v.GetType().GetName() != r.Kind || v.Status != r.Status || v.CloseTime == nil || v.TaskQueue != "sdk-canary" || v.HistoryLength != int64(len(r.Events)) {
			return nil, fmt.Errorf("SDK visibility mismatch %s", id)
		}
		seen[id] = true
	}
	return l, nil
}

type execution struct {
	Shard        int32
	Workflow, ID string
	Next         int64
	Data, State  []byte
}
type current struct {
	Shard         int32
	Workflow, ID  string
	State, Status int32
}

// RowToStructByPos requires both held and stopped reads to follow node field order.
const historyNodesSQL = `SELECT shard_id,encode(branch_id,'hex')::uuid::text,node_id,data,-txn_id,prev_txn_id
 FROM history_node WHERE tree_id=uuid_send($1::text::uuid) ORDER BY node_id,txn_id`

type node struct {
	Shard  int32
	Branch string
	First  int64
	Data   []byte
	Tx     int64
	Prev   int64
}
type visible struct {
	ID, Workflow, Kind, Queue string
	Status                    int32
	Closed                    bool
	Length                    int64
}
type snapshot struct {
	Namespace  string
	Executions []execution
	Current    []current
	Nodes      map[string][]node
	Visibility []visible
}

func query[T any](ctx context.Context, tx pgx.Tx, sql string, args ...any) ([]T, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[T])
}

func inspect(ctx context.Context, db string, fn func(pgx.Tx) error) error {
	if !regexp.MustCompile("^canary_(visibility_)?([gr]{4}|frontend|history|matching|worker)$").MatchString(db) {
		return fmt.Errorf("invalid canary database")
	}
	cfg, err := pgx.ParseConfig("host=127.0.0.1 port=5432 sslmode=disable")
	if err != nil {
		return err
	}
	cfg.Database = db
	cfg.User = os.Getenv("SQL_USER")
	cfg.Password = os.Getenv("SQL_PASSWORD")
	cfg.RuntimeParams["default_transaction_read_only"] = "on"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	return fn(tx)
}

func collect(ctx context.Context, l *ledger) (*snapshot, error) {
	db, vis := os.Getenv("DBNAME"), os.Getenv("VISIBILITY_DBNAME")
	if !regexp.MustCompile("^canary_([gr]{4}|frontend|history|matching|worker)$").MatchString(db) || vis != "canary_visibility_"+db[len("canary_"):] {
		return nil, fmt.Errorf("database pair mismatch")
	}
	s := &snapshot{Nodes: map[string][]node{}}
	err := inspect(ctx, db, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT encode(id,'hex')::uuid::text FROM namespaces WHERE name=$1", l.Namespace).Scan(&s.Namespace); err != nil {
			return err
		}
		var err error
		s.Executions, err = query[execution](ctx, tx, `SELECT shard_id, workflow_id, encode(run_id,'hex')::uuid::text,
 next_event_id,data,state FROM executions WHERE namespace_id=uuid_send($1::text::uuid)`, s.Namespace)
		if err != nil {
			return err
		}
		s.Current, err = query[current](ctx, tx, `SELECT shard_id, workflow_id, encode(run_id,'hex')::uuid::text,
 state,status FROM current_executions WHERE namespace_id=uuid_send($1::text::uuid)`, s.Namespace)
		if err != nil {
			return err
		}
		for id := range l.Runs {
			s.Nodes[id], err = query[node](ctx, tx, historyNodesSQL, id)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = inspect(ctx, vis, func(tx pgx.Tx) error {
		var e error
		s.Visibility, e = query[visible](ctx, tx, `SELECT run_id::text,workflow_id,workflow_type_name,task_queue,status,
 close_time IS NOT NULL,history_length FROM executions_visibility WHERE namespace_id=$1`, s.Namespace)
		return e
	})
	return s, err
}

func validate(l *ledger, s *snapshot) error {
	if len(l.Runs) != expectedRoots()*3 {
		return fmt.Errorf("row counts")
	}
	return validateClosed(l, s, expectedRoots()*2, func(run) string { return "sdk-canary" }, false)
}

func validateClosed(l *ledger, s *snapshot, pointers int, queue func(run) string, allowCanceled bool) error {
	if len(s.Executions) != len(l.Runs) || len(s.Current) != pointers || len(s.Visibility) != len(l.Runs) {
		return fmt.Errorf("row counts")
	}
	shards := map[string]int32{}
	for _, x := range s.Executions {
		r, ok := l.Runs[x.ID]
		var info persistence.WorkflowExecutionInfo
		var state persistence.WorkflowExecutionState
		if !ok || shards[x.ID] != 0 || x.Shard <= 0 || x.Workflow != r.Workflow || x.Next != int64(len(r.Events)+1) ||
			proto.Unmarshal(x.Data, &info) != nil || proto.Unmarshal(x.State, &state) != nil ||
			info.NamespaceId != s.Namespace || info.WorkflowId != r.Workflow || info.WorkflowTypeName != r.Kind || info.TaskQueue != queue(r) || info.CloseTime == nil ||
			state.RunId != x.ID || state.Status != r.Status || state.State != server.WORKFLOW_EXECUTION_STATE_COMPLETED {
			return fmt.Errorf("execution %s", x.ID)
		}
		shards[x.ID] = x.Shard
		vh := info.VersionHistories
		var branch persistence.HistoryBranch
		if len(vh.GetHistories()) != 1 || vh.CurrentVersionHistoryIndex != 0 || proto.Unmarshal(vh.Histories[0].BranchToken, &branch) != nil || branch.TreeId != x.ID || len(branch.Ancestors) != 0 {
			return fmt.Errorf("history branch %s", x.ID)
		}
		n := 0
		for _, b := range s.Nodes[x.ID] {
			var batch history.History
			if b.Shard != x.Shard || b.Branch != branch.BranchId || b.First != int64(n+1) || proto.Unmarshal(b.Data, &batch) != nil || len(batch.Events) == 0 {
				return fmt.Errorf("history batch %s", x.ID)
			}
			for _, event := range batch.Events {
				if n >= len(r.Events) || event.EventId != int64(n+1) || !proto.Equal(event, r.Events[n]) {
					return fmt.Errorf("history event %s/%d", x.ID, n+1)
				}
				n++
			}
		}
		if n != len(r.Events) {
			return fmt.Errorf("history length %s", x.ID)
		}
	}
	seen := map[string]bool{}
	for _, c := range s.Current {
		r, ok := l.Runs[c.ID]
		terminal := r.Status == enum.WORKFLOW_EXECUTION_STATUS_COMPLETED || (allowCanceled && r.Status == enum.WORKFLOW_EXECUTION_STATUS_CANCELED)
		if os.Getenv("CANARY_POLICY_HISTORY") == "true" && (r.Workflow == "policy-default" || r.Workflow == "policy-terminate") {
			terminal = r.Status == enum.WORKFLOW_EXECUTION_STATUS_TERMINATED
		}
		if !ok || seen[c.Workflow] || c.Workflow != r.Workflow || c.Shard != shards[c.ID] || c.State != int32(server.WORKFLOW_EXECUTION_STATE_COMPLETED) || !terminal || c.Status != int32(r.Status) {
			return fmt.Errorf("current %s", c.ID)
		}
		seen[c.Workflow] = true
	}
	seen = map[string]bool{}
	for _, v := range s.Visibility {
		r, ok := l.Runs[v.ID]
		if !ok || seen[v.ID] || v.Workflow != r.Workflow || v.Kind != r.Kind || v.Queue != queue(r) || v.Status != int32(r.Status) || !v.Closed || v.Length != int64(len(r.Events)) {
			return fmt.Errorf("visibility %s", v.ID)
		}
		seen[v.ID] = true
	}
	return nil
}

func runCheck() error {
	if (len(os.Args) != 2 && len(os.Args) != 4) || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions PostgreSQL and one ledger directory")
	}
	if len(os.Args) == 2 && os.Getenv("CANARY_RETRY_HISTORY") == "true" {
		return checkActivities(os.Args[1], "retry.json", "parallel-retries", "RetryHandoff")
	}
	if len(os.Args) == 2 && os.Getenv("CANARY_RETRY") == "true" {
		return checkActivities(os.Args[1], "retry.json", "parallel-retries", "ParallelRetries")
	}
	if len(os.Args) == 2 && (os.Getenv("CANARY_WINDOW") == "true" || os.Getenv("CANARY_WINDOW_HISTORY") == "true") {
		return checkActivities(os.Args[1], "window.json", "activity-window", "ActivityWindow")
	}
	if len(os.Args) == 2 && (os.Getenv("CANARY_CHILD_CANCEL") == "true" || os.Getenv("CANARY_CHILD_HISTORY") == "true" || os.Getenv("CANARY_POLICY_HISTORY") == "true") {
		return checkChildCancel(os.Args[1])
	}
	if len(os.Args) == 2 && (os.Getenv("CANARY_SIGNAL_CHAIN") == "true" || os.Getenv("CANARY_SIGNAL_HISTORY") == "true") {
		return checkSignalChain(os.Args[1])
	}
	if len(os.Args) == 2 && (os.Getenv("CANARY_TIMER_TIMEOUT") == "true" || os.Getenv("CANARY_TIMER_HANDOFF") == "true") {
		return checkTimer(os.Args[1])
	}
	if os.Getenv("CANARY_RESET_HANDOFF") == "true" {
		if len(os.Args) == 4 {
			return checkOpen(os.Args[1], os.Args[2], os.Args[3])
		}
		return checkReset(os.Args[1])
	}
	if len(os.Args) == 2 && os.Getenv("CANARY_RESET_SIGNALS") == "true" {
		return checkReset(os.Args[1])
	}
	if len(os.Args) == 2 && os.Getenv("CANARY_LOCAL_HISTORY") == "true" {
		return checkLocal(os.Args[1])
	}
	if len(os.Args) == 4 {
		if os.Getenv("CANARY_BATCH_CANCEL") == "true" {
			return fmt.Errorf("batch cancellation requires a stopped ledger")
		}
		return checkOpen(os.Args[1], os.Args[2], os.Args[3])
	}
	if os.Getenv("CANARY_BATCH_CANCEL") == "true" {
		return checkBatch(os.Args[1])
	}
	if os.Getenv("CANARY_SEARCH_ATTRIBUTES") == "true" {
		return checkSearch(os.Args[1])
	}
	l, err := load(os.Args[1])
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := collect(ctx, l)
	if err != nil {
		return err
	}
	if os.Getenv("CANARY_SPLIT_APPEND") == "true" && os.Getenv("DBNAME") == "canary_history" {
		if err := verifySplit(os.Args[1], s); err != nil {
			return err
		}
	}
	if err := validate(l, s); err != nil {
		return err
	}
	if os.Getenv("CANARY_CURSOR") == "true" {
		if err := verifyPageBatches(os.Args[1], s); err != nil {
			return err
		}
	}
	fmt.Printf("%s verified executions=%d current=%d histories=%d visibility=%d\n",
		l.Namespace, len(s.Executions), len(s.Current), len(s.Nodes), len(s.Visibility))
	return controls(l, s)
}

func main() {
	if err := runCheck(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
