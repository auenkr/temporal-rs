package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	common "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestHistoryRetentionLive(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" ||
		os.Getenv("DBNAME") != "temporal_scanner_eval" || os.Getenv("VISIBILITY_DBNAME") != "temporal_scanner_eval_visibility" {
		t.Fatal("requires disposable Actions scanner databases")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	serverEnv, err := serverEnvironment()
	must(err)
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	switch owner := os.Getenv("RETENTION_HISTORY"); owner {
	case cluster.Go, cluster.Rust:
		impl["history"] = owner
	default:
		t.Fatalf("unknown History implementation %q", owner)
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	must(err)
	defer c.Kill()
	owners := serviceOwners(t, c, "history", 7234, impl["history"], nil, false)
	env, err := scenarios.Setup(ctx, c)
	must(err)
	defer env.Close()
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	must(err)
	id := ns.NamespaceInfo.Id
	if !strings.HasPrefix(env.Namespace, "evals-") || ns.GetConfig().GetWorkflowExecutionRetentionTtl().AsDuration() != 24*time.Hour {
		t.Fatal("unexpected scanner namespace or retention")
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer conn.Close()
	h := historyservice.NewHistoryServiceClient(conn)
	after := func(e *common.WorkflowExecution) (*historyservice.DescribeMutableStateResponse, error) {
		return h.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{NamespaceId: id, Execution: e, ArchetypeId: chasm.WorkflowArchetypeID})
	}
	start := func(name string, closeRun bool) *common.WorkflowExecution {
		run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: name, TaskQueue: "retention-" + uuid.NewString()}, "RetentionFixture")
		must(err)
		if closeRun {
			must(env.Client.TerminateWorkflow(ctx, name, run.GetRunID(), "fixture"))
		}
		return &common.WorkflowExecution{WorkflowId: name, RunId: run.GetRunID()}
	}
	target := start("retention-"+uuid.NewString(), true)
	active := start(target.WorkflowId, false)
	recent := start("retention-"+uuid.NewString(), true)
	dir := t.TempDir()
	controls := map[string]*common.WorkflowExecution{"target": target, "running": active, "recent": recent}
	for label, execution := range controls {
		resp, err := after(execution)
		must(err)
		data, err := proto.Marshal(resp)
		must(err)
		must(os.WriteFile(filepath.Join(dir, label), data, 0600))
	}
	open := func(db string) *sql.DB {
		store, err := sql.Open("pgx", "postgres://temporal:temporal@127.0.0.1:5432/"+db+"?sslmode=disable")
		must(err)
		t.Cleanup(func() { store.Close() })
		return store
	}
	db, vis := open(os.Getenv("DBNAME")), open(os.Getenv("VISIBILITY_DBNAME"))
	check := func(pass int) {
		t.Helper()
		for label, e := range controls {
			want := [5]int{1, 1, 1, 1, 1}
			if label == "target" {
				want[1] = 0
				if pass > 0 {
					want = [5]int{}
				}
			}
			var got [5]int
			deadline := time.Now().Add(20 * time.Second)
			for {
				must(db.QueryRowContext(ctx, `SELECT
				 (SELECT count(*) FROM executions WHERE namespace_id=decode(replace($1,'-',''),'hex') AND workflow_id=$2 AND run_id=decode(replace($3,'-',''),'hex')),
				 (SELECT count(*) FROM current_executions WHERE namespace_id=decode(replace($1,'-',''),'hex') AND workflow_id=$2 AND run_id=decode(replace($3,'-',''),'hex')),
				 (SELECT count(*) FROM history_tree WHERE tree_id=decode(replace($3,'-',''),'hex')),
				 EXISTS(SELECT FROM history_node WHERE tree_id=decode(replace($3,'-',''),'hex'))::int`, id, e.WorkflowId, e.RunId).Scan(&got[0], &got[1], &got[2], &got[3]))
				must(vis.QueryRowContext(ctx, "SELECT count(*) FROM executions_visibility WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3", id, e.WorkflowId, e.RunId).Scan(&got[4]))
				if got == want {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("pass %d %s got %v want %v", pass, label, got, want)
				}
				time.Sleep(100 * time.Millisecond)
			}
			state, err := after(e)
			if want[0] == 0 {
				if status.Code(err) != codes.NotFound {
					t.Fatalf("deleted execution still readable: %v", err)
				}
			} else {
				must(err)
				seed, err := os.ReadFile(filepath.Join(dir, label))
				must(err)
				var original historyservice.DescribeMutableStateResponse
				must(proto.Unmarshal(seed, &original))
				if !proto.Equal(original.DatabaseMutableState, state.DatabaseMutableState) {
					t.Fatalf("%s mutable state changed", label)
				}
			}
			t.Logf("pass=%d %s run=%s rows=%v", pass, label, e.RunId, got)
		}
	}
	check(0)
	for pass := 1; pass <= 2; pass++ {
		cmd := exec.CommandContext(ctx, os.Getenv("RETENTION_TEST"), "--ignored", "--exact", "live_retention", "--nocapture")
		cmd.Env = append(os.Environ(), "SEEDS="+dir, "FIXTURE_NAMESPACE="+env.Namespace, "FIXTURE_ID="+id,
			"TARGET_WORKFLOW="+target.WorkflowId, "TARGET_RUN="+target.RunId, fmt.Sprintf("PASS=%d", pass))
		out, err := cmd.CombinedOutput()
		t.Logf("%s", out)
		must(err)
		if !strings.Contains(string(out), "1 passed") {
			t.Fatal("Rust adapter did not run")
		}
		check(pass)
		serviceOwners(t, c, "history", 7234, impl["history"], owners, false)
	}
}
