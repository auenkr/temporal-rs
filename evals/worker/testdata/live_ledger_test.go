package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func ledgerWait(ctx workflow.Context) error {
	ctx.Done().Receive(ctx, nil)
	return ctx.Err()
}

func TestLiveLedger(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "live_ledger" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	connect := func() *pgx.Conn {
		db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/live_ledger?sslmode=disable")
		must(err)
		return db
	}
	db := connect()
	defer func() { db.Close(ctx) }()
	_, err := db.Exec(ctx, `CREATE TABLE eval_targets(ns text, wid text, rid text, credited boolean DEFAULT false, PRIMARY KEY(ns,wid,rid))`)
	must(err)
	serverEnv, err := serverEnvironment()
	must(err)
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: serverEnv, LogDir: t.TempDir()})
	must(err)
	defer servers.Kill()
	verify := func(side string) {
		pid := servers.PIDs()["history"]
		actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
		must(err)
		want, err := filepath.EvalSymlinks(binaries[side])
		must(err)
		if actual != want {
			t.Fatalf("History %s expected %s", actual, want)
		}
		t.Logf("History pid=%d executable=%s", pid, actual)
	}
	verify(cluster.Go)
	for _, next := range []string{cluster.Rust, cluster.Go} {
		name := "ledger-to-" + next
		env, err := scenarios.SetupNamespace(ctx, servers, name)
		must(err)
		defer env.Close()
		api := env.Client.WorkflowService()
		desc, err := api.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: name})
		must(err)
		ns := desc.NamespaceInfo.Id
		poller := worker.New(env.Client, name, worker.Options{})
		poller.RegisterWorkflow(ledgerWait)
		must(poller.Start())
		defer poller.Stop()
		type target struct{ Wid, Rid string }
		request := func(x target) string {
			return uuid.NewSHA1(uuid.Nil, []byte("job:cancel:"+x.Wid+":"+x.Rid)).String()
		}
		issue := func(x target, id string) {
			_, err := api.RequestCancelWorkflowExecution(ctx, &workflowservice.RequestCancelWorkflowExecutionRequest{
				Namespace: name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: x.Wid, RunId: x.Rid},
				RequestId: id, Identity: "ledger", Reason: "batch",
			})
			must(err)
			err = env.Client.GetWorkflow(ctx, x.Wid, x.Rid).Get(ctx, nil)
			if !temporal.IsCanceledError(err) {
				t.Fatalf("%s expected canceled, got %v", x.Wid, err)
			}
		}
		winner := func(x target) string {
			var data []byte
			must(db.QueryRow(ctx, `SELECT data FROM executions WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2 AND run_id=uuid_send($3::text::uuid)`, ns, x.Wid, x.Rid).Scan(&data))
			var info persistence.WorkflowExecutionInfo
			must(proto.Unmarshal(data, &info))
			if !info.CancelRequested {
				return ""
			}
			return info.CancelRequestId
		}
		credit := func(x target) int64 {
			if winner(x) != request(x) {
				return 0
			}
			tag, err := db.Exec(ctx, `UPDATE eval_targets SET credited=true WHERE ns=$1 AND wid=$2 AND rid=$3 AND NOT credited`, ns, x.Wid, x.Rid)
			must(err)
			return tag.RowsAffected()
		}
		load := func() []target {
			rows, err := db.Query(ctx, `SELECT wid,rid FROM eval_targets WHERE ns=$1 ORDER BY wid`, ns)
			must(err)
			items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[target])
			must(err)
			return items
		}
		for i := range 12 {
			wid := fmt.Sprintf("w%d", i)
			if i == 11 {
				wid = "z-control"
			}
			run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: wid, TaskQueue: name}, ledgerWait)
			must(err)
			_, err = db.Exec(ctx, `INSERT INTO eval_targets(ns,wid,rid) VALUES($1,$2,$3)`, ns, wid, run.GetRunID())
			must(err)
		}
		control := uuid.NewString()
		for i, x := range load() {
			if i < 3 {
				issue(x, request(x))
				if i < 2 && credit(x) != 1 {
					t.Fatalf("missing initial receipt %s", x.Wid)
				}
			} else if x.Wid == "z-control" {
				issue(x, control)
			}
		}
		must(db.Close(ctx))
		must(servers.SwapHistory(ctx, next))
		verify(next)
		db = connect()
		var added int64
		items := load()
		if len(items) != 12 {
			t.Fatal("incomplete manifest")
		}
		for i, x := range items {
			before := winner(x)
			want := request(x)
			if x.Wid == "z-control" {
				want = control
			}
			if i < 3 || x.Wid == "z-control" {
				if before != want {
					t.Fatalf("lost winner %s got %q want %q", x.Wid, before, want)
				}
			} else if before != "" {
				t.Fatalf("unexpected preexisting winner %s", x.Wid)
			}
			issue(x, request(x))
			if winner(x) != want {
				t.Fatalf("wrong winner after replay %s", x.Wid)
			}
			it := env.Client.GetWorkflowHistory(ctx, x.Wid, x.Rid, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var requested, closed int
			for it.HasNext() {
				event, err := it.Next()
				must(err)
				switch event.EventType {
				case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED:
					requested++
				case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED:
					closed++
				}
			}
			n := credit(x)
			if requested != 1 || closed != 1 || credit(x) != 0 || (x.Wid == "z-control" && n != 0) {
				t.Fatalf("%s requested=%d closed=%d added=%d", x.Wid, requested, closed, n)
			}
			added += n
			t.Logf("%s %s run=%s winner=%s added=%d", name, x.Wid, x.Rid, want, n)
		}
		if added != 9 {
			t.Fatalf("expected nine recovered credits, got %d", added)
		}
		t.Logf("%s saved=2 recovered=9 credited=11 control=0", name)
	}
}
