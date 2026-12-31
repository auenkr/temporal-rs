package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

const resizeTarget = "demo/fixture"

var resizeConflict = errors.New("resize identity reused for another size")

func resizeFailover() bool { return os.Getenv("RESIZE_PG_ROOT") != "" }
func revisionName() string {
	if resizeFailover() {
		return "resize-failover"
	}
	return "resize-revision"
}
func resizeCluster(t *testing.T, action string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "bash", os.Getenv("RESIZE_PG_SCRIPT"), action).CombinedOutput()
	t.Logf("resize postgres %s: %s", action, out)
	if err != nil {
		logs, _ := filepath.Glob(filepath.Join(os.Getenv("RESIZE_PG_ROOT"), "postgres-*.log"))
		for _, path := range logs {
			data, _ := os.ReadFile(path)
			t.Logf("%s: %s", path, data)
		}
	}
	require.NoError(t, err)
}
func resizeDB(ctx context.Context) (*pgx.Conn, error) {
	if root := os.Getenv("RESIZE_PG_ROOT"); root != "" {
		node, err := os.ReadFile(filepath.Join(root, "current"))
		if err != nil {
			return nil, err
		}
		return pgx.Connect(ctx, "host="+filepath.Join(root, "s"+strings.TrimSpace(string(node)))+" port=5432 user=postgres dbname=postgres sslmode=disable")
	}
	return pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/"+os.Getenv("DBNAME")+"?sslmode=disable")
}

type resizeAllocation struct {
	Revision, Current     int64
	Before, After, Result string
	Existing              bool
}

// Serialize only on the target. Duplicate lookups precede any increment, even
// when another operation has since advanced the target's revision.
func resizeTransaction(ctx context.Context, target, key, size string, delivery []string) (resizeAllocation, error) {
	var out resizeAllocation
	db, err := resizeDB(ctx)
	if err != nil {
		return out, err
	}
	defer db.Close(ctx)
	tx, err := db.Begin(ctx)
	if err != nil {
		return out, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `INSERT INTO eval_resize_targets(target) VALUES($1) ON CONFLICT DO NOTHING`, target); err != nil {
		return out, err
	}
	var applied int64
	if err = tx.QueryRow(ctx, `SELECT issued, capacity, applied FROM eval_resize_targets WHERE target=$1 FOR UPDATE`, target).Scan(&out.Current, &out.Before, &applied); err != nil {
		return out, err
	}
	out.After = out.Before
	var bound string
	err = tx.QueryRow(ctx, `SELECT revision, desired FROM eval_resize_ops WHERE target=$1 AND operation=$2`, target, key).Scan(&out.Revision, &bound)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if delivery != nil {
			return out, errors.New("unreserved activity")
		}
		out.Current++
		out.Revision = out.Current
		if _, err = tx.Exec(ctx, `INSERT INTO eval_resize_ops VALUES($1,$2,$3,$4)`, target, key, out.Revision, size); err != nil {
			return out, err
		}
		if _, err = tx.Exec(ctx, `UPDATE eval_resize_targets SET issued=$2 WHERE target=$1`, target, out.Current); err != nil {
			return out, err
		}
	case err != nil:
		return out, err
	case bound != size:
		return out, resizeConflict
	default:
		out.Existing = true
	}
	if delivery != nil {
		if fmt.Sprint(out.Revision) != delivery[6] {
			return out, errors.New("changed revision on delivery")
		}
		switch {
		case !resizeFailover() && delivery[3] == "miss-"+size && delivery[5] == "1":
			out.Result = "dropped"
		case out.Revision != out.Current:
			out.Result = "rejected"
		case applied == out.Revision:
			out.Result = "duplicate"
		default:
			if _, err = tx.Exec(ctx, `UPDATE eval_resize_targets SET capacity=$2, applied=$3 WHERE target=$1`, target, size, out.Revision); err != nil {
				return out, err
			}
			out.After = size
			out.Result = "commit"
			if resizeFailover() && delivery[3] == "miss-"+size && delivery[5] == "1" {
				out.Result = "lost-reply"
			}
		}
	}
	return out, tx.Commit(ctx)
}

// The Actions test binary also serves as a disposable allocator process.
func TestResizeAllocatorProcess(t *testing.T) {
	key := os.Getenv("RESIZE_OPERATION")
	if key == "" {
		t.Skip("allocator subprocess only")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a, err := resizeTransaction(ctx, resizeTarget, key, os.Getenv("RESIZE_SIZE"), nil)
	require.NoError(t, err)
	if os.Getenv("RESIZE_CRASH") == "yes" {
		require.False(t, a.Existing)
		os.Exit(42)
	}
	require.True(t, a.Existing)
	require.Equal(t, os.Getenv("RESIZE_EXPECT"), fmt.Sprint(a.Revision))
}
func restartAllocator(t *testing.T, key, size, expected string) {
	exe, err := os.Executable()
	require.NoError(t, err)
	for _, mode := range []string{"yes", "no"} {
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestResizeAllocatorProcess$")
		cmd.Env = append(os.Environ(), "RESIZE_OPERATION="+key, "RESIZE_SIZE="+size, "RESIZE_CRASH="+mode, "RESIZE_EXPECT="+expected)
		output, err := cmd.CombinedOutput()
		if mode == "yes" {
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", output)
			require.Equal(t, 42, exit.ExitCode(), "%s", output)
			if resizeFailover() {
				resizeCluster(t, "promote")
			}
		} else {
			require.NoError(t, err, "%s", output)
		}
		t.Logf("resize allocator pid=%d crash=%s revision=%s key=%s", cmd.Process.Pid, mode, expected, key)
	}
}
func setupResizeAllocator(t *testing.T, ctx context.Context) {
	db, err := resizeDB(ctx)
	require.NoError(t, err)
	defer db.Close(ctx)
	_, err = db.Exec(ctx, `CREATE TABLE eval_resize_targets(target text PRIMARY KEY, issued bigint NOT NULL DEFAULT 0, capacity text NOT NULL DEFAULT '2', applied bigint NOT NULL DEFAULT 0);
 CREATE TABLE eval_resize_ops(target text REFERENCES eval_resize_targets, operation text NOT NULL, revision bigint NOT NULL, desired text NOT NULL, PRIMARY KEY(target,operation), UNIQUE(target,revision))`)
	require.NoError(t, err)
	// Compete through independent database connections, outside the serial TCP fixture.
	type result struct {
		a   resizeAllocation
		err error
		key string
	}
	start := make(chan struct{})
	done := make(chan result, 16)
	for i := 0; i < 16; i++ {
		go func() {
			<-start
			key := fmt.Sprintf("op-%d", i%8)
			a, err := resizeTransaction(ctx, "demo/parallel", key, "7", nil)
			done <- result{a, err, key}
		}()
	}
	close(start)
	revisions := map[string]int64{}
	created := 0
	for i := 0; i < 16; i++ {
		r := <-done
		require.NoError(t, r.err)
		if !r.a.Existing {
			created++
		}
		if rev, ok := revisions[r.key]; ok {
			require.Equal(t, rev, r.a.Revision)
		}
		revisions[r.key] = r.a.Revision
	}
	require.Equal(t, 8, created)
	require.Len(t, revisions, 8)
	var values []int64
	for _, v := range revisions {
		values = append(values, v)
	}
	require.ElementsMatch(t, []int64{1, 2, 3, 4, 5, 6, 7, 8}, values)
	_, err = resizeTransaction(ctx, "demo/parallel", "op-0", "2", nil)
	require.ErrorIs(t, err, resizeConflict)
	a, err := resizeTransaction(ctx, "demo/other", "op-0", "2", nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, a.Revision)
	t.Logf("resize concurrent allocations=16 created=%d revisions=%v conflicting reuse rejected independent target=%d", created, revisions, a.Revision)
}
func resizeOperation(fields []string) string { b, _ := json.Marshal(fields[:4]); return string(b) }
