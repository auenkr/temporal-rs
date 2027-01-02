package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	enumsspb "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/mysql"
	"google.golang.org/protobuf/proto"
)

// Only the fixture loader can write the isolated MySQL copy. Neither reader
// receives its DSN. Copy only the rows needed for the stopped inventory case.
func mysqlFixture(ctx context.Context, t *testing.T) (*sql.DB, func()) {
	t.Helper()
	const name = "archive_restart_rust_go_inventory"
	if os.Getenv("DBNAME") != name || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable inventory database")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	pg, err := sql.Open("pgx", "postgres://temporal:temporal@127.0.0.1:5432/"+name+"?sslmode=disable")
	check(err)
	t.Cleanup(func() { pg.Close() })
	my, err := sql.Open("mysql", "root:temporal@tcp(127.0.0.1:33306)/"+name+"?parseTime=true")
	check(err)
	t.Cleanup(func() { my.Close() })
	return my, func() {
		t.Helper()
		src, err := pg.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
		check(err)
		defer src.Rollback()
		dst, err := my.BeginTx(ctx, nil)
		check(err)
		defer dst.Rollback()
		for _, table := range []string{"history_scheduled_tasks", "executions", "current_executions", "history_tree", "history_node"} {
			query := "SELECT * FROM " + table
			if table == "history_scheduled_tasks" {
				query += " WHERE category_id=5"
			}
			rows, err := src.QueryContext(ctx, query)
			check(err)
			columns, err := rows.Columns()
			check(err)
			_, err = dst.ExecContext(ctx, "DELETE FROM "+table)
			check(err)
			insert := fmt.Sprintf("INSERT INTO %s (`%s`) VALUES (%s)", table, strings.Join(columns, "`,`"), strings.TrimSuffix(strings.Repeat("?,", len(columns)), ","))
			for rows.Next() {
				values := make([]any, len(columns))
				targets := make([]any, len(values))
				for i := range values {
					targets[i] = &values[i]
				}
				check(rows.Scan(targets...))
				_, err = dst.ExecContext(ctx, insert, values...)
				check(err)
			}
			check(rows.Err())
			check(rows.Close())
		}
		check(dst.Commit())
	}
}

// Unlike mysqlFixture, these connections only inspect service-written rows.
func serviceEvidence(ctx context.Context, t *testing.T, backend, name, run, successor string, eventCount int) (func() string, func() bool, func() *pb.HistoryBranch) {
	t.Helper()
	driver, dsn, bind := "pgx", "postgres://temporal:temporal@127.0.0.1:5432/"+name+"?sslmode=disable", "$1"
	if backend == "mysql" {
		driver, dsn, bind = "mysql", "temporal:temporal@tcp(127.0.0.1:33306)/"+name, "?"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	id := uuid.MustParse(run)
	filter := "position(convert_to($2,'UTF8') in t.data)>0"
	if backend == "mysql" {
		filter = "locate(?,t.data)>0"
	}
	evidence := func() string {
		t.Helper()
		var taskID, next, version int64
		var data, current []byte
		err := db.QueryRowContext(ctx, `SELECT t.task_id,t.data,e.next_event_id,e.db_record_version,c.run_id
FROM executions e JOIN history_scheduled_tasks t ON t.shard_id=e.shard_id AND t.category_id=5
JOIN current_executions c ON c.shard_id=e.shard_id AND c.namespace_id=e.namespace_id AND c.workflow_id=e.workflow_id
WHERE e.run_id=`+bind+" AND "+filter, id[:], run).Scan(&taskID, &data, &next, &version, &current)
		if err != nil {
			t.Fatal(err)
		}
		var task pb.ArchivalTaskInfo
		if proto.Unmarshal(data, &task) != nil || task.RunId != run || task.TaskId != taskID || next != int64(eventCount+1) {
			t.Fatal("inconsistent service-created archive task")
		}
		if actual, err := uuid.FromBytes(current); err != nil || actual.String() != successor {
			t.Fatal("current execution does not match successor")
		}
		timers, err := db.QueryContext(ctx, "SELECT data FROM timer_tasks")
		if err != nil {
			t.Fatal(err)
		}
		defer timers.Close()
		for timers.Next() {
			var raw []byte
			var timer pb.TimerTaskInfo
			if timers.Scan(&raw) != nil || proto.Unmarshal(raw, &timer) != nil {
				t.Fatal("unreadable timer task")
			}
			if timer.RunId == run && timer.TaskType == enumsspb.TASK_TYPE_DELETE_HISTORY_EVENT {
				t.Fatal("premature retention timer")
			}
		}
		if err := timers.Err(); err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("%d/%x/%d/%x", taskID, data, version, current)
	}
	deleted := func() bool {
		t.Helper()
		var count int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM executions WHERE run_id="+bind, id[:]).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count == 0
	}
	branch := func() *pb.HistoryBranch {
		t.Helper()
		var raw []byte
		if err := db.QueryRowContext(ctx, "SELECT data FROM executions WHERE run_id="+bind, id[:]).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var info pb.WorkflowExecutionInfo
		if err := proto.Unmarshal(raw, &info); err != nil {
			t.Fatal(err)
		}
		v := info.GetVersionHistories()
		index := v.GetCurrentVersionHistoryIndex()
		if index < 0 || int(index) >= len(v.GetHistories()) {
			t.Fatal("missing current version history")
		}
		var token pb.HistoryBranch
		if err := proto.Unmarshal(v.Histories[index].BranchToken, &token); err != nil {
			t.Fatal(err)
		}
		return &token
	}
	return evidence, deleted, branch
}
