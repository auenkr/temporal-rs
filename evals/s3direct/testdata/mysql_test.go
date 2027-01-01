package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/mysql"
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
