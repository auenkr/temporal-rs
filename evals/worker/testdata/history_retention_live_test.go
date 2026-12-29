package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	servercommon "go.temporal.io/server/common"
	scannerhistory "go.temporal.io/server/service/worker/scanner/history"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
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
	for _, role := range []string{"frontend", "history"} {
		owner := os.Getenv("RETENTION_" + strings.ToUpper(role))
		if owner == "" && role == "frontend" {
			owner = cluster.Go
		}
		if owner != cluster.Go && owner != cluster.Rust {
			t.Fatalf("unknown %s implementation %q", role, owner)
		}
		impl[role] = owner
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	must(err)
	defer c.Kill()
	owners := c.PIDs()
	verifyOwners := func() {
		t.Helper()
		current := c.PIDs()
		for _, role := range cluster.Services {
			pid := current[role]
			path, err := verifiedExecutable(pid, impl[role])
			must(err)
			cmd, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
			must(err)
			args := strings.Split(strings.TrimSuffix(string(cmd), "\x00"), "\x00")
			if pid != owners[role] || !slices.Equal(args[1:], []string{"--allow-no-auth", "start", "--service", role}) {
				t.Fatalf("unexpected %s process pid=%d args=%q", role, pid, args)
			}
			t.Logf("%s %s pid=%d executable=%s", role, impl[role], pid, path)
		}
		for role, port := range map[string]int{"frontend": 7233, "history": 7234} {
			out, err := exec.Command("ss", "-H", "-ltnp", fmt.Sprintf("sport = :%d", port)).CombinedOutput()
			must(err)
			listener := strings.TrimSpace(string(out))
			if strings.Contains(listener, "\n") || strings.Count(listener, "pid=") != 1 || !strings.Contains(listener, fmt.Sprintf("pid=%d,", owners[role])) {
				t.Fatalf("unexpected %s listener on %d: %s", role, port, listener)
			}
			t.Log(listener)
		}
	}
	verifyOwners()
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
	server := os.Getenv("RETENTION_SERVER") == "1"
	scheduled := os.Getenv("RETENTION_CRON") == "1"
	if scheduled && !server {
		t.Fatal("cron requires the injected server")
	}
	ids := map[string]string{}
	after := func(e *common.WorkflowExecution) (*historyservice.DescribeMutableStateResponse, error) {
		return h.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{NamespaceId: ids[e.RunId], Execution: e, ArchetypeId: chasm.WorkflowArchetypeID})
	}
	start := func(cli client.Client, namespaceID, name string, closeRun bool) *common.WorkflowExecution {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: name, TaskQueue: "retention-" + uuid.NewString()}, "RetentionFixture")
		must(err)
		if closeRun {
			must(cli.TerminateWorkflow(ctx, name, run.GetRunID(), "fixture"))
		}
		ids[run.GetRunID()] = namespaceID
		return &common.WorkflowExecution{WorkflowId: name, RunId: run.GetRunID()}
	}
	target := start(env.Client, id, "retention-"+uuid.NewString(), true)
	active := start(env.Client, id, target.WorkflowId, false)
	recent := start(env.Client, id, "retention-"+uuid.NewString(), true)
	dir := t.TempDir()
	open := func(db string) *sql.DB {
		store, err := sql.Open("pgx", "postgres://temporal:temporal@127.0.0.1:5432/"+db+"?sslmode=disable")
		must(err)
		t.Cleanup(func() { store.Close() })
		return store
	}
	db, vis := open(os.Getenv("DBNAME")), open(os.Getenv("VISIBILITY_DBNAME"))
	persisted := os.Getenv("RETENTION_PERSISTED") == "1"
	ageSeed := func(target, active *common.WorkflowExecution) {
		id := ids[target.RunId]
		if os.Getenv("RETENTION_POLLER") != "1" || target.RunId == active.RunId || target.WorkflowId != active.WorkflowId {
			t.Fatal("expected isolated poller with a distinct running successor")
		}
		original, err := after(target)
		must(err)
		old := original.GetDatabaseMutableState()
		if old.GetExecutionState().GetRunId() != target.RunId || old.GetExecutionState().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_TERMINATED {
			t.Fatal("seed is not the terminated run")
		}
		nsBytes, runBytes, current := uuid.MustParse(id), uuid.MustParse(target.RunId), uuid.MustParse(active.RunId)
		var raw []byte
		must(db.QueryRowContext(ctx, "SELECT data FROM executions WHERE namespace_id=$1 AND workflow_id=$2 AND run_id=$3", nsBytes[:], target.WorkflowId, runBytes[:]).Scan(&raw))
		var info pb.WorkflowExecutionInfo
		must(proto.Unmarshal(raw, &info))
		if info.NamespaceId != id || info.WorkflowId != target.WorkflowId || !proto.Equal(info.LastUpdateTime, old.GetExecutionInfo().GetLastUpdateTime()) {
			t.Fatal("mismatched persisted target")
		}
		updated := time.Now().UTC().Add(-27 * time.Hour)
		info.LastUpdateTime = timestamppb.New(updated)
		aged, err := proto.Marshal(&info)
		must(err)
		// Compare the original bytes and require the exact same-ID successor.
		result, err := db.ExecContext(ctx, `UPDATE executions e SET data=$1
			WHERE e.namespace_id=$2 AND e.workflow_id=$3 AND e.run_id=$4 AND e.data=$5
			AND EXISTS (SELECT 1 FROM current_executions c WHERE c.shard_id=e.shard_id
			AND c.namespace_id=e.namespace_id AND c.workflow_id=e.workflow_id AND c.run_id=$6)`,
			aged, nsBytes[:], target.WorkflowId, runBytes[:], raw, current[:])
		must(err)
		n, err := result.RowsAffected()
		must(err)
		if n != 1 {
			t.Fatalf("expected one aged fixture row, got %d", n)
		}
		fresh, err := after(target)
		must(err)
		old.ExecutionInfo.LastUpdateTime = info.LastUpdateTime
		if !proto.Equal(old, fresh.DatabaseMutableState) {
			t.Fatal("History did not reload the exact aged state")
		}
		if !server {
			t.Setenv("SEEDED_UPDATE_NS", fmt.Sprint(updated.UnixNano()))
		}
		t.Logf("verified persisted seed namespace=%s run=%s updated=%s", id, target.RunId, updated)
	}
	controls := map[string]*common.WorkflowExecution{"target": target, "running": active, "recent": recent}
	if persisted {
		ageSeed(target, active)
	}
	if server {
		other, err := scenarios.Setup(ctx, c)
		must(err)
		defer other.Close()
		second, err := other.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: other.Namespace})
		must(err)
		otherID := second.GetNamespaceInfo().GetId()
		if !persisted || otherID == "" || otherID == id || other.Namespace == env.Namespace || second.GetConfig().GetWorkflowExecutionRetentionTtl().AsDuration() != 24*time.Hour {
			t.Fatal("expected independent namespace with identical retention")
		}
		controls["outside"] = start(other.Client, otherID, target.WorkflowId, true)
		controls["successor"] = start(other.Client, otherID, target.WorkflowId, false)
		ageSeed(controls["outside"], controls["successor"])
	}
	for label, execution := range controls {
		resp, err := after(execution)
		must(err)
		data, err := proto.Marshal(resp)
		must(err)
		must(os.WriteFile(filepath.Join(dir, label), data, 0600))
	}
	check := func(pass int) {
		t.Helper()
		for label, e := range controls {
			id := ids[e.RunId]
			want := [5]int{1, 1, 1, 1, 1}
			if label == "target" || label == "outside" {
				want[1] = 0
				if label == "target" && pass > 0 {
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
	if os.Getenv("RETENTION_POLLER") == "1" {
		inventory := open("temporal_history_inventory_eval")
		trees := map[string]uuid.UUID{}
		branches := map[string]*common.WorkflowExecution{"target": target, "running": active, "recent": recent}
		if server {
			branches["outside"] = controls["outside"]
		}
		wantSkips := 0
		if persisted {
			branches["young"] = target
			wantSkips = 1
		}
		// Keep the inventory invisible until the first cron run has closed.
		seed, err := inventory.BeginTx(ctx, nil)
		must(err)
		defer seed.Rollback()
		for label, e := range branches {
			id := ids[e.RunId]
			age := 72 * time.Hour
			if label == "young" {
				age = 47 * time.Hour
			}
			tree, branch := uuid.New(), uuid.New()
			trees[label] = tree
			shard := servercommon.WorkflowIDToHistoryShard(id, e.WorkflowId, 4)
			data, err := proto.Marshal(&pb.HistoryTreeInfo{
				BranchInfo: &pb.HistoryBranch{TreeId: tree.String(), BranchId: branch.String()},
				ForkTime:   timestamppb.New(time.Now().Add(-age)),
				Info:       id + ":" + e.WorkflowId + ":" + e.RunId,
			})
			must(err)
			_, err = seed.ExecContext(ctx, "INSERT INTO history_tree (shard_id,tree_id,branch_id,data,data_encoding) VALUES ($1,$2,$3,$4,'Proto3')", shard, tree[:], branch[:], data)
			must(err)
			_, err = seed.ExecContext(ctx, "INSERT INTO history_node (shard_id,tree_id,branch_id,node_id,txn_id,data,data_encoding) VALUES ($1,$2,$3,1,-1,$4,'Proto3')", shard, tree[:], branch[:], []byte{1})
			must(err)
		}
		var cmd *exec.Cmd
		var output bytes.Buffer
		launch := func(pass int) *exec.Cmd {
			cmd := exec.CommandContext(ctx, os.Getenv("RETENTION_TEST"), "--ignored", "--exact", "live_retention", "--nocapture")
			base := os.Environ()
			if server {
				config := filepath.Join(filepath.Dir(os.Getenv("DYNAMIC_CONFIG")), "history-retention-server.yaml")
				if !filepath.IsAbs(config) {
					t.Fatal("expected absolute scanner config path")
				}
				base = append(serverEnv, "DYNAMIC_CONFIG_FILE_PATH="+config, "GITHUB_ACTIONS=true",
					"WORKER_GRPC_PORT=7249", "WORKER_MEMBERSHIP_PORT=6949", "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1",
					"TEMPORAL_WORKER_HISTORY_SCANNER_EVAL=1", "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+env.Namespace)
			}
			cmd.Env = append(base, "SEEDS="+dir, "FIXTURE_NAMESPACE="+env.Namespace, "FIXTURE_ID="+id,
				"TARGET_WORKFLOW="+target.WorkflowId, "TARGET_RUN="+target.RunId, fmt.Sprintf("PASS=%d", pass))
			output.Reset()
			cmd.Stdout, cmd.Stderr = &output, &output
			must(cmd.Start())
			t.Cleanup(func() {
				if cmd.ProcessState == nil {
					cmd.Process.Kill()
					cmd.Wait()
					t.Log(output.String())
				}
			})
			return cmd
		}
		first, wantErrors := 1, 0
		if server && !scheduled {
			first, wantErrors = 2, 1
		}
		if !scheduled {
			must(seed.Commit())
		}
		const schedule = "@every 15s"
		var chain, original, previous, next, stock string
		for pass := first; pass <= 3; pass++ {
			if !server || pass == first {
				cmd = launch(pass)
			}
			owner := fmt.Sprintf("retention-poller-%d", pass)
			if server {
				owner = "temporal-system@127.0.0.1:7249"
			}
			queue := "temporal-sys-history-scanner-taskqueue-0"
			var scan client.WorkflowRun
			if scheduled && pass > 1 {
				scan = env.Client.GetWorkflow(ctx, chain, next)
			} else {
				opts := client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}
				if scheduled {
					opts.CronSchedule = schedule
					chain = opts.ID
				}
				scan, err = env.Client.ExecuteWorkflow(ctx, opts, "temporal-sys-history-scanner-workflow")
				must(err)
				original = scan.GetRunID()
			}
			wait, stop := context.WithTimeout(ctx, 40*time.Second)
			if scheduled {
				// Get follows the chain. Wait for this run only, then inspect its full history.
				_, err = env.Client.GetWorkflowHistory(wait, chain, scan.GetRunID(), true, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT).Next()
			} else {
				err = scan.Get(wait, nil)
			}
			stop()
			must(err)
			it := env.Client.GetWorkflowHistory(ctx, scan.GetID(), scan.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var started, completed, workflows int
			var due time.Time
			var successor string
			var dispatched bool
			var progress scannerhistory.ScavengerHeartbeatDetails
			for it.HasNext() {
				event, err := it.Next()
				must(err)
				if scheduled {
					if a := event.GetWorkflowExecutionStartedEventAttributes(); a != nil {
						delay := a.GetFirstWorkflowTaskBackoff().AsDuration()
						if a.GetCronSchedule() != schedule || delay <= 0 || delay > 15*time.Second || a.GetTaskQueue().GetName() != queue || a.GetWorkflowType().GetName() != "temporal-sys-history-scanner-workflow" {
							t.Fatalf("unexpected scheduled start %v", a)
						}
						if pass > 1 && (a.GetInitiator() != enums.CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE || a.GetContinuedExecutionRunId() != previous || a.GetFirstExecutionRunId() != original) {
							t.Fatalf("broken retention cron chain %v", a)
						}
						due = event.EventTime.AsTime().Add(delay)
					}
					if event.GetWorkflowTaskStartedEventAttributes() != nil && !dispatched {
						if due.IsZero() || event.EventTime.AsTime().Before(due) {
							t.Fatalf("early cron task %v due %v", event.EventTime, due)
						}
						dispatched = true
					}
					if a := event.GetWorkflowExecutionCompletedEventAttributes(); a != nil {
						successor = a.GetNewExecutionRunId()
					}
				}
				if a := event.GetWorkflowTaskCompletedEventAttributes(); a != nil {
					if a.Identity != owner {
						t.Fatalf("unexpected workflow owner %s", a.Identity)
					}
					workflows++
				}
				if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
					if a.Identity != owner || a.Attempt != 1 {
						t.Fatalf("unexpected activity start %v", a)
					}
					started++
				}
				if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
					must(json.Unmarshal(a.Result.Payloads[0].Data, &progress))
					completed++
				}
			}
			successes, skips := 3, wantSkips
			if scheduled {
				if !dispatched || successor == "" || successor == scan.GetRunID() || successor == original || successor == previous {
					t.Fatalf("invalid cron successor %q for %s", successor, scan.GetRunID())
				}
				previous, next = scan.GetRunID(), successor
				t.Logf("scheduled retention pass=%d run=%s due=%s next=%s", pass, previous, due, next)
				if pass == 1 {
					successes, skips = 0, 0
				} else {
					wantErrors = 1
				}
			}
			if workflows == 0 || started != 1 || completed != 1 || int(progress.SuccessCount) != successes || int(progress.ErrorCount) != wantErrors || int(progress.SkipCount) != skips || progress.CurrentPage != 1 {
				t.Fatalf("pass %d workflow=%d activity=%d/%d progress=%+v", pass, workflows, started, completed, progress)
			}
			marker := "verified retention poller"
			if server {
				marker = "verified injected Worker shutdown and one exact Admin deletion"
				out, err := exec.Command("ss", "-H", "-ltnp", "sport = :7249").CombinedOutput()
				must(err)
				if !strings.Contains(string(out), fmt.Sprintf("pid=%d,", cmd.Process.Pid)) {
					t.Fatalf("missing Worker listener %s", out)
				}
				cron, err := env.Client.DescribeWorkflowExecution(ctx, "temporal-sys-history-scanner", "")
				must(err)
				if scheduled {
					run := cron.WorkflowExecutionInfo.Execution.RunId
					if pass == 1 {
						stock = run
					}
					events := env.Client.GetWorkflowHistory(ctx, "temporal-sys-history-scanner", run, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					event, err := events.Next()
					must(err)
					if run != stock || event.GetWorkflowExecutionStartedEventAttributes().GetCronSchedule() != "0 */12 * * *" || events.HasNext() {
						t.Fatal("stock schedule changed or dispatched during the probe")
					}
					if pass == 1 {
						check(0)
						must(seed.Commit())
					}
					if pass == 3 {
						must(env.Client.TerminateWorkflow(ctx, chain, next, "retention cron verified"))
					}
				}
				t.Logf("injected pid=%d cron=%s progress=%+v", cmd.Process.Pid, cron.WorkflowExecutionInfo.Execution.RunId, progress)
			}
			if !server || pass == 3 {
				must(os.WriteFile(filepath.Join(dir, fmt.Sprintf("done-%d", pass)), nil, 0600))
				err = cmd.Wait()
				t.Log(output.String())
				must(err)
				if !strings.Contains(output.String(), marker) {
					t.Fatal("poller checks missing")
				}
			}
			for label, tree := range trees {
				want := 1
				if pass == 3 && label == "target" {
					want = 0
				}
				var branches, nodes int
				must(inventory.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM history_tree WHERE tree_id=$1), (SELECT count(*) FROM history_node WHERE tree_id=$1)", tree[:]).Scan(&branches, &nodes))
				if branches != want || nodes != want {
					t.Fatalf("pass %d %s inventory tree=%d nodes=%d expected %d", pass, label, branches, nodes, want)
				}
				t.Logf("pass=%d %s inventory=%d/%d", pass, label, branches, nodes)
			}
			check(pass - 1)
			verifyOwners()
			t.Logf("verified scoped pass=%d run=%s owner=%s", pass, scan.GetRunID(), owner)
		}
		return
	}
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
		verifyOwners()
	}
}
