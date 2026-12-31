// Overlaid into cmd/evals. The inventory has its own schema, never the server's.
package main

import (
	"bytes"
	"context"
	dbsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	apierror "go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/adminservice/v1"
	serverenum "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/service/worker/scanner"
	scannerhistory "go.temporal.io/server/service/worker/scanner/history"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Only scanner clients use this loopback proxy. All cluster traffic stays
// on the original History listener.
type scannerFault struct {
	historyservice.UnimplementedHistoryServiceServer
	upstream historyservice.HistoryServiceClient
	early    string
	later    string
	mu       sync.Mutex
	phase    int
	reads    [2][2]int
}

func (f *scannerFault) DescribeMutableState(ctx context.Context, req *historyservice.DescribeMutableStateRequest) (*historyservice.DescribeMutableStateResponse, error) {
	run := req.GetExecution().GetRunId()
	f.mu.Lock()
	phase := f.phase
	if run == f.early && phase == 0 && f.reads[0][0] == 0 {
		f.reads[0][0]++
		f.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "one transient scanner inspection")
	}
	f.mu.Unlock()
	resp, err := f.upstream.DescribeMutableState(ctx, req)
	if err == nil && (run == f.early || run == f.later) {
		f.mu.Lock()
		if run == f.early {
			f.reads[phase][0]++
		} else {
			f.reads[phase][1]++
		}
		f.mu.Unlock()
	}
	return resp, err
}

func scanStore(ctx context.Context, t *testing.T, cli client.Client, ns, side string, resume bool, cmd *exec.Cmd, server *cluster.Cluster) {
	const inventory = "temporal_history_inventory_eval"
	const queue = "temporal-sys-history-scanner-taskqueue-0"
	scenario := os.Getenv("SCENARIO")
	crash := strings.HasPrefix(scenario, "history-kill-")
	rustFirst := scenario == "history-kill-rust-go"
	baseline := scenario == "history-kill-go-go"
	if os.Getenv("DBNAME") != "temporal_scanner_eval" || os.Getenv("SQL_HOST") != "127.0.0.1" || !strings.HasPrefix(ns, "evals-") || (!crash && scenario != "history-store" && scenario != "history-server" && scenario != "history-shutdown") {
		t.Fatal("disposable scanner cluster required")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	address := net.JoinHostPort("127.0.0.1", os.Getenv("SQL_PORT"))
	user, password := os.Getenv("SQL_USER"), os.Getenv("SQL_PASSWORD")
	plugin := os.Getenv("SQL_PLUGIN")
	driver, dsn := "pgx", fmt.Sprintf("postgres://%s:%s@%s/%s", user, password, address, inventory)
	current := "SELECT current_database()"
	if plugin == "mysql8" {
		driver, dsn = "mysql", fmt.Sprintf("%s:%s@tcp(%s)/%s", user, password, address, inventory)
		current = "SELECT DATABASE()"
	}
	db, err := dbsql.Open(driver, dsn)
	must(err)
	defer db.Close()
	var name string
	must(db.QueryRowContext(ctx, current).Scan(&name))
	if name != inventory {
		t.Fatal("unexpected inventory database", name)
	}
	factory := sql.NewFactory(config.SQL{PluginName: plugin, DatabaseName: inventory, User: user, Password: password, ConnectAddr: address, ConnectProtocol: "tcp", MaxConns: 10, MaxIdleConns: 10}, resolver.NewNoopResolver(), "active", log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
	defer factory.Close()
	store, err := factory.NewExecutionStore()
	must(err)
	manager := persistence.NewExecutionManager(store, serialization.NewSerializer(), nil, log.NewNoopLogger(), func() int { return 4 << 20 }, func() bool { return false })
	defer manager.Close()
	transient := os.Getenv("SCANNER_TRANSIENT") == "1"
	endpoint := "127.0.0.1:7234"
	if transient {
		postgres := (plugin == "postgres12" || plugin == "postgres12_pgx") && address == "127.0.0.1:5432"
		mysql := plugin == "mysql8" && address == "127.0.0.1:33306"
		if !crash || (!postgres && !mysql) || os.Getenv("GITHUB_ACTIONS") != "true" {
			t.Fatal("transient scanner requires disposable SQL crash fixture")
		}
		endpoint = "127.0.0.1:17234"
	}
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, resp any, cc *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := next(ctx, method, req, resp, cc, opts...); err != nil {
			return serviceerror.FromStatus(status.Convert(err))
		}
		return nil
	}))
	must(err)
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	if server == nil && cmd == nil {
		if !crash || rustFirst || os.Getenv("SCANNER_CRASH_NAMESPACE") != ns {
			t.Fatal("invalid child worker")
		}
		w := scanner.HistoryWorkerForEval(cli, manager, history, true)
		must(w.Start())
		defer w.Stop()
		<-ctx.Done()
		return
	}
	staging := os.Getenv("STAGING_SCANNER") != ""
	imported := staging && os.Getenv("IMPORT_HISTORY") != ""
	fixture := cli
	if staging {
		if scenario != "history-store" || os.Getenv("GITHUB_ACTIONS") != "true" || plugin != "postgres12" || address != "127.0.0.1:5432" || side != os.Getenv("STAGING_SCANNER") {
			t.Fatal("staging requires isolated Actions PostgreSQL")
		}
		// Keep the scanner workflow itself in the original long-lived namespace.
		ns = "evals-retention-" + uuid.NewString()
		_, err = cli.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
			Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(30 * time.Second),
			IsGlobalNamespace: imported,
		})
		must(err)
		fixture, err = client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
		must(err)
		defer fixture.Close()
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			_, err = fixture.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: ns})
			if err == nil || time.Now().After(deadline) {
				must(err)
				break
			}
		}
	}
	desc, err := cli.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	must(err)
	nsid := desc.NamespaceInfo.Id
	start := func(id string) client.WorkflowRun {
		if imported {
			id = "source-" + id
		}
		r, err := fixture.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "eval-unpolled"}, "fixture")
		must(err)
		return r
	}
	live, closed := start("live"), start("closed")
	must(fixture.TerminateWorkflow(ctx, closed.GetID(), closed.GetRunID(), "fixture"))
	terminated := time.Now()
	read := func(r client.WorkflowRun) *historypb.History {
		it := fixture.GetWorkflowHistory(ctx, r.GetID(), r.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		h := &historypb.History{}
		for it.HasNext() {
			event, err := it.Next()
			must(err)
			h.Events = append(h.Events, event)
		}
		if len(h.Events) == 0 {
			t.Fatal("empty source history")
		}
		return h
	}
	before := map[string]*historypb.History{}
	published := map[uuid.UUID]uuid.UUID{}
	var clusterDB *dbsql.DB
	var expiredImport *historyservice.ImportWorkflowExecutionRequest
	if staging {
		if desc.Config.WorkflowExecutionRetentionTtl.AsDuration() != 30*time.Second {
			t.Fatal("unexpected staging retention")
		}
		// Mirror real branch identities only. The scanner never writes to the cluster store.
		source, err := dbsql.Open(driver, strings.TrimSuffix(dsn, inventory)+"temporal_scanner_eval")
		must(err)
		defer source.Close()
		if imported {
			clusterDB = source
			copyRun := func(original client.WorkflowRun) client.WorkflowRun {
				execution := &commonpb.WorkflowExecution{WorkflowId: original.GetID(), RunId: original.GetRunID()}
				raw, err := history.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{
					NamespaceId: nsid, Request: &adminservice.GetWorkflowExecutionRawHistoryRequest{
						NamespaceId: nsid, Execution: execution, StartEventId: 1, MaximumPageSize: 100,
					},
				})
				must(err)
				page := raw.GetResponse()
				if len(page.GetHistoryBatches()) == 0 || len(page.NextPageToken) != 0 || page.VersionHistory == nil {
					t.Fatal("expected complete source history")
				}
				target := &commonpb.WorkflowExecution{WorkflowId: strings.TrimPrefix(original.GetID(), "source-"), RunId: uuid.NewString()}
				req := &historyservice.ImportWorkflowExecutionRequest{
					NamespaceId: nsid, Execution: target, HistoryBatches: page.HistoryBatches, VersionHistory: page.VersionHistory,
				}
				if target.WorkflowId == "closed" {
					expiredImport = proto.Clone(req).(*historyservice.ImportWorkflowExecutionRequest)
				}
				stage, err := history.ImportWorkflowExecution(ctx, req)
				must(err)
				if len(stage.Token) == 0 {
					t.Fatal("missing import token")
				}
				req.Token, req.HistoryBatches = stage.Token, nil
				commit, err := history.ImportWorkflowExecution(ctx, req)
				must(err)
				copy := fixture.GetWorkflow(ctx, target.WorkflowId, target.RunId)
				if len(commit.Token) != 0 || !proto.Equal(read(original), read(copy)) {
					t.Fatal("import changed history", target.WorkflowId)
				}
				return copy
			}
			live, closed = copyRun(live), copyRun(closed)
		}
		for _, r := range []client.WorkflowRun{live, closed} {
			before[r.GetID()] = read(r)
			if imported {
				rows, err := source.QueryContext(ctx, "SELECT data FROM timer_tasks WHERE position(convert_to($1,'UTF8') IN data)>0", r.GetRunID())
				must(err)
				deletes := 0
				for rows.Next() {
					var data []byte
					must(rows.Scan(&data))
					var task pb.TimerTaskInfo
					must(proto.Unmarshal(data, &task))
					if task.TaskType != serverenum.TASK_TYPE_DELETE_HISTORY_EVENT {
						continue
					}
					deletes++
					events := before[r.GetID()].Events
					delay := task.VisibilityTime.AsTime().Sub(events[len(events)-1].EventTime.AsTime())
					if task.NamespaceId != nsid || task.WorkflowId != r.GetID() || task.RunId != r.GetRunID() || delay < 30*time.Second || delay > 31*time.Second+time.Millisecond {
						t.Fatalf("unexpected imported retention timer %s delay=%s", r.GetID(), delay)
					}
					t.Logf("%s imported retention timer delay=%s", os.Getenv("IMPORT_HISTORY"), delay)
				}
				must(rows.Err())
				must(rows.Close())
				if (r.GetID() == "closed" && deletes != 1) || (r.GetID() == "live" && deletes != 0) {
					t.Fatalf("%s imported delete timers=%d", r.GetID(), deletes)
				}
			}
			tree := uuid.MustParse(r.GetRunID())
			var raw []byte
			must(source.QueryRowContext(ctx, "SELECT branch_id FROM history_tree WHERE tree_id=$1", tree[:]).Scan(&raw))
			published[tree], err = uuid.FromBytes(raw)
			must(err)
		}
	}
	var fault scannerFault
	probes := map[int]client.WorkflowRun{}
	if transient {
		for _, i := range []int{2, 180} {
			id := fmt.Sprintf("probe-%d", i)
			for common.WorkflowIDToHistoryShard(nsid, id, 4) != 1 {
				id += "x"
			}
			probes[i] = start(id)
		}
		fault.early, fault.later = probes[2].GetRunID(), probes[180].GetRunID()
		upstream, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		must(err)
		defer upstream.Close()
		fault.upstream = historyservice.NewHistoryServiceClient(upstream)
		listener, err := net.Listen("tcp", endpoint)
		must(err)
		proxy := grpc.NewServer()
		historyservice.RegisterHistoryServiceServer(proxy, &fault)
		go proxy.Serve(listener)
		defer proxy.Stop()
	}
	bind := func(q string) string {
		if plugin == "mysql8" {
			return q
		}
		for i := 1; strings.Contains(q, "?"); i++ {
			q = strings.Replace(q, "?", fmt.Sprintf("$%d", i), 1)
		}
		return q
	}
	// The dedicated schema must be empty before seeding each trial.
	tables := []string{"history_node", "history_tree"}
	for _, table := range tables {
		var n int
		must(db.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&n))
		if n != 0 {
			t.Fatalf("%s has %d unexpected records", table, n)
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	must(err)
	defer tx.Rollback()
	want := map[uuid.UUID]string{}
	var committed, blocked, blockedTree uuid.UUID
	seed := func(index int, label, info string, shard int32, age time.Duration, keep bool) {
		tree := uuid.MustParse(fmt.Sprintf("00000000-0000-0000-0000-%012d", index))
		branch := uuid.New()
		if staging && (label == "live" || label == "closed" || strings.HasPrefix(label, "stage-") || strings.HasPrefix(label, "orphan:")) {
			tree = uuid.MustParse(info[strings.LastIndex(info, ":")+1:])
			if label == "live" || label == "closed" {
				branch = published[tree]
			}
		}
		if label == "committed" {
			committed = branch
		}
		if label == "blocked" {
			blocked = branch
			blockedTree = tree
		}
		data, err := proto.Marshal(&pb.HistoryTreeInfo{BranchInfo: &pb.HistoryBranch{TreeId: tree.String(), BranchId: branch.String()}, ForkTime: timestamppb.New(time.Now().Add(-age)), Info: info})
		must(err)
		_, err = tx.ExecContext(ctx, bind("INSERT INTO history_tree (shard_id,tree_id,branch_id,data,data_encoding) VALUES (?,?,?,?,'Proto3')"), shard, tree[:], branch[:], data)
		must(err)
		_, err = tx.ExecContext(ctx, bind("INSERT INTO history_node (shard_id,tree_id,branch_id,node_id,txn_id,data,data_encoding) VALUES (?,?,?,1,-1,?,'Proto3')"), shard, tree[:], branch[:], []byte{1})
		must(err)
		if keep {
			want[branch] = label
		}
	}
	old := 72 * time.Hour
	offset := 0
	if crash {
		offset = 100
		// Go reports its first fetched cursor immediately. Rust should
		// report the last fully completed page, so block it on page two.
		first := 1
		if rustFirst {
			first = 101
		}
		for i := 1; i <= 200; i++ {
			// Leave unrelated keys between the two deletes. InnoDB's
			// range delete can also lock the next key after its range.
			if probe := probes[i]; probe != nil {
				seed(i, probe.GetID(), nsid+":"+probe.GetID()+":"+probe.GetRunID(), 1, old, true)
			} else if i == first || i == first+49 {
				label := "committed"
				if i > first {
					label = "blocked"
				}
				id := "orphan:" + label
				for common.WorkflowIDToHistoryShard(nsid, id, 4) != 1 {
					id += "x"
				}
				seed(i, label, nsid+":"+id+":"+uuid.NewString(), 1, old, false)
			} else {
				seed(i, "first-page", "young", 1, time.Hour, true)
			}
		}
	} else {
		for i := 1; i <= 100; i++ {
			seed(i, "first-page", "young", 1, time.Hour, true)
		}
	}
	for i, r := range []client.WorkflowRun{live, closed} {
		seed(101+offset+i, r.GetID(), nsid+":"+r.GetID()+":"+r.GetRunID(), common.WorkflowIDToHistoryShard(nsid, r.GetID(), 4), old, true)
		if staging {
			seed(101+i, "stage-"+r.GetID(), nsid+":"+r.GetID()+":"+r.GetRunID(), common.WorkflowIDToHistoryShard(nsid, r.GetID(), 4), old, true)
		}
	}
	for i := 0; !crash && i < 2; i++ {
		id := fmt.Sprintf("orphan:%d", i)
		for common.WorkflowIDToHistoryShard(nsid, id, 4) != int32(i+2) {
			id += "x"
		}
		seed(103+i, id, nsid+":"+id+":"+uuid.NewString(), int32(i+2), old, false)
	}
	seed(105+offset, "invalid-info", "malformed", 1, old, true)
	seed(106+offset, "invalid-namespace", "invalid:bad:"+uuid.NewString(), common.WorkflowIDToHistoryShard("invalid", "bad", 4), old, true)
	seed(107+offset, "young", nsid+":young:"+uuid.NewString(), common.WorkflowIDToHistoryShard(nsid, "young", 4), time.Hour, true)
	must(tx.Commit())
	page, err := manager.GetAllHistoryTreeBranches(ctx, &persistence.GetAllHistoryTreeBranchesRequest{PageSize: 100})
	must(err)
	if len(page.Branches) != 100 || len(page.NextPageToken) == 0 {
		t.Fatal("missing SQL cursor")
	}
	for i, b := range page.Branches {
		if transient && i == 1 {
			if b.Info != nsid+":"+probes[2].GetID()+":"+fault.early {
				t.Fatal("unexpected early inspection", b.Info)
			}
			continue
		}
		if (!crash || rustFirst) && b.Info != "young" {
			t.Fatal("unexpected first page", b.Info)
		}
	}
	startWorkflowWorker := func() {
		wf := scanner.HistoryWorkerForEval(cli, nil, nil, false)
		must(wf.Start())
		t.Cleanup(wf.Stop)
	}
	workflowID := "temporal-sys-history-scanner"
	if server == nil {
		startWorkflowWorker()
	} else {
		workflowID = "eval-history-server"
	}
	var stopFirst func()
	var lock *dbsql.Tx
	var killed *exec.Cmd
	if crash {
		lock, err = db.BeginTx(ctx, &dbsql.TxOptions{Isolation: dbsql.LevelReadCommitted})
		must(err)
		defer lock.Rollback()
		var row int
		must(lock.QueryRowContext(ctx, bind("SELECT 1 FROM history_node WHERE shard_id=1 AND tree_id=? AND branch_id=? AND node_id=1 AND txn_id=-1 FOR UPDATE"), blockedTree[:], blocked[:]).Scan(&row))
		killed = cmd
		if !rustFirst {
			killed = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestScannerCrashWorker$", "-test.v")
			killed.Env = append(os.Environ(), "SCANNER_CRASH_NAMESPACE="+ns)
		}
		killed.Stdout, killed.Stderr = os.Stdout, os.Stderr
		must(killed.Start())
		defer killed.Process.Kill()
	}
	if resume {
		// Use a real Go SQL cursor. Make one already visited row malformed
		// after the checkpoint, so a full rescan changes both error and skip totals.
		first := worker.New(cli, queue, worker.Options{Identity: "go-sql-checkpoint", DisableWorkflowWorker: true})
		first.RegisterActivityWithOptions(func(ctx context.Context) error {
			activity.RecordHeartbeat(ctx, scannerhistory.ScavengerHeartbeatDetails{SkipCount: 100, CurrentPage: 1, NextPageToken: page.NextPageToken})
			return errors.New("SQL scanner handoff")
		}, activity.RegisterOptions{Name: "temporal-sys-history-scanner-scvg-activity"})
		must(first.Start())
		var once sync.Once
		defer once.Do(first.Stop)
		stopFirst = func() { once.Do(first.Stop) }
	}

	run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowID, TaskQueue: queue}, "temporal-sys-history-scanner-workflow")
	must(err)
	expectedAttempt := int32(1)
	if crash {
		expectedAttempt = 2
		waits := "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query ILIKE '%delete%history_node%'"
		if plugin == "mysql8" {
			waits = "SELECT count(*) FROM performance_schema.data_lock_waits w JOIN performance_schema.data_locks l ON w.REQUESTING_ENGINE_LOCK_ID=l.ENGINE_LOCK_ID WHERE l.OBJECT_SCHEMA=DATABASE() AND l.OBJECT_NAME='history_node'"
		}
		var checkpoint scannerhistory.ScavengerHeartbeatDetails
		var primary *dbsql.DB
		if transient {
			primary, err = dbsql.Open(driver, strings.TrimSuffix(dsn, inventory)+"temporal_scanner_eval")
			must(err)
			defer primary.Close()
		}
		durable := func(identity string) {
			var raw []byte
			query := `SELECT data FROM activity_info_maps
				WHERE namespace_id=uuid_send($1::text::uuid) AND workflow_id=$2 AND run_id=uuid_send($3::text::uuid)`
			if plugin == "mysql8" {
				query = `SELECT data FROM activity_info_maps
					WHERE namespace_id=UUID_TO_BIN(?) AND workflow_id=? AND run_id=UUID_TO_BIN(?)`
			}
			must(primary.QueryRowContext(ctx, query, nsid, run.GetID(), run.GetRunID()).Scan(&raw))
			var info pb.ActivityInfo
			must(proto.Unmarshal(raw, &info))
			if info.Attempt != 1 || info.StartedIdentity != identity || info.LastHeartbeatUpdateTime == nil || len(info.LastHeartbeatDetails.GetPayloads()) != 1 {
				t.Fatalf("unexpected durable activity attempt=%d issuer=%q", info.Attempt, info.StartedIdentity)
			}
			var saved scannerhistory.ScavengerHeartbeatDetails
			must(json.Unmarshal(info.LastHeartbeatDetails.Payloads[0].Data, &saved))
			if !reflect.DeepEqual(saved, checkpoint) {
				t.Fatalf("SQL heartbeat %+v differs from API %+v", saved, checkpoint)
			}
			t.Logf("durable %s heartbeat page=%d success=%d error=%d skip=%d", identity, saved.CurrentPage, saved.SuccessCount, saved.ErrorCount, saved.SkipCount)
		}
		var issuer string
		for deadline := time.Now().Add(35 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			var waiting, left int
			must(db.QueryRowContext(ctx, waits).Scan(&waiting))
			must(db.QueryRowContext(ctx, bind("SELECT count(*) FROM history_node WHERE branch_id=?"), committed[:]).Scan(&left))
			state, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			must(err)
			if waiting > 0 && left == 0 && len(state.PendingActivities) == 1 {
				a := state.PendingActivities[0]
				if a.Attempt == 1 && len(a.HeartbeatDetails.GetPayloads()) > 0 {
					must(json.Unmarshal(a.HeartbeatDetails.Payloads[0].Data, &checkpoint))
					if checkpoint.CurrentPage == 1 && bytes.Equal(checkpoint.NextPageToken, page.NextPageToken) {
						if transient {
							fault.mu.Lock()
							reads := fault.reads[0]
							fault.mu.Unlock()
							if reads != [2]int{1, 1} {
								if time.Now().After(deadline) || reads[0] > 1 || reads[1] > 1 {
									t.Fatalf("unexpected pre-crash probe counts %v", reads)
								}
								continue
							}
							issuer = a.LastWorkerIdentity
							durable(issuer)
							if rustFirst && (checkpoint.ErrorCount != 1 || checkpoint.SkipCount != 99 || checkpoint.SuccessCount != 0) {
								t.Fatalf("missing transient error in completed prefix %+v", checkpoint)
							}
							if !rustFirst && (checkpoint.ErrorCount != 0 || checkpoint.SkipCount != 0 || checkpoint.SuccessCount != 0) {
								t.Fatalf("unexpected Go read-ahead %+v", checkpoint)
							}
						}
						if rustFirst && (a.LastWorkerIdentity != "rust" || (!transient && checkpoint.SkipCount != 100)) {
							t.Fatalf("unsafe Rust cursor %+v", checkpoint)
						}
						if !rustFirst && a.LastWorkerIdentity != "go" {
							t.Fatalf("unexpected Go issuer %s", a.LastWorkerIdentity)
						}
						t.Logf("SIGKILL %s after committed delete with blocked second delete, page %d skip %d success %d", a.LastWorkerIdentity, checkpoint.CurrentPage, checkpoint.SkipCount, checkpoint.SuccessCount)
						break
					}
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("no confirmed mid-page checkpoint, waiting %d committed row %d checkpoint %+v", waiting, left, checkpoint)
			}
		}
		must(killed.Process.Kill())
		var exit *exec.ExitError
		if !errors.As(killed.Wait(), &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatal("expected SIGKILL")
		}
		if transient {
			durable(issuer)
			fault.mu.Lock()
			fault.phase = 1
			fault.mu.Unlock()
		}
		must(lock.Rollback())
		// Both SQL stores delete the tree row first in the same transaction.
		// Wait for rollback, so the replacement must really delete this branch.
		verify, err := db.BeginTx(ctx, nil)
		must(err)
		defer verify.Rollback()
		var row int
		must(verify.QueryRowContext(ctx, bind("SELECT 1 FROM history_tree WHERE shard_id=1 AND tree_id=? AND branch_id=? FOR UPDATE"), blockedTree[:], blocked[:]).Scan(&row))
		must(verify.Rollback())
		if baseline {
			// The pinned Go loader has already advertised the end of page one.
			want[blocked] = "skipped by Go read-ahead"
		}
	}
	if resume || rustFirst {
		expectedAttempt = 2
		if resume {
			for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
				state, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				must(err)
				if len(state.PendingActivities) == 1 && state.PendingActivities[0].Attempt == 2 && state.PendingActivities[0].HeartbeatDetails != nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("checkpoint not persisted")
				}
			}
			stopFirst()
		}
		b := page.Branches[0].BranchInfo
		data, err := proto.Marshal(&pb.HistoryTreeInfo{BranchInfo: b, ForkTime: timestamppb.New(time.Now().Add(-old)), Info: "already-visited"})
		must(err)
		id := uuid.MustParse(b.BranchId)
		changed, err := db.ExecContext(ctx, bind("UPDATE history_tree SET data=? WHERE branch_id=?"), data, id[:])
		must(err)
		n, err := changed.RowsAffected()
		must(err)
		if n != 1 {
			t.Fatal("missing checkpoint sentinel")
		}
	}
	qps := 100
	if server != nil {
		qps = 20
	}
	if scenario == "history-shutdown" {
		for deadline := time.Now().Add(time.Minute); ; time.Sleep(100 * time.Millisecond) {
			state, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			must(err)
			if len(state.PendingActivities) == 1 {
				a := state.PendingActivities[0]
				if a.Attempt == 1 && a.LastWorkerIdentity == side && a.LastHeartbeatTime != nil {
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("no active server scanner heartbeat")
			}
		}
		stopped := time.Now()
		must(server.StopService("worker"))
		t.Logf("SIGTERM stopped %s during scan in %s", side, time.Since(stopped))
		if time.Since(stopped) > 10*time.Second {
			t.Fatal("shutdown did not interrupt rate wait")
		}
		side = "go"
		expectedAttempt = 2
		startWorkflowWorker()
	}
	if side == "go" {
		w := scanner.HistoryWorkerAtRate(cli, manager, history, true, qps)
		must(w.Start())
		defer w.Stop()
	} else if server == nil {
		cmd.Stdout = os.Stdout
		must(cmd.Start())
		defer cmd.Process.Kill()
	}
	bounded, cancel := context.WithTimeout(ctx, 7*time.Minute)
	defer cancel()
	must(run.Get(bounded, nil))
	if side == "rust" && !staging {
		must(cmd.Process.Signal(os.Interrupt))
		must(cmd.Wait())
	}
	it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var counts scannerhistory.ScavengerHeartbeatDetails
	started := false
	var began time.Time
	for it.HasNext() {
		e, err := it.Next()
		must(err)
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			began = e.EventTime.AsTime()
			started = a.Identity == side && a.Attempt == expectedAttempt
			if scenario == "history-shutdown" && (a.LastFailure == nil || a.LastFailure.GetTimeoutFailureInfo() != nil) {
				t.Fatalf("expected retry from shutdown, got %v", a.LastFailure)
			}
			if crash && a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType() != enumspb.TIMEOUT_TYPE_HEARTBEAT {
				t.Fatalf("unexpected retry reason %v", a.LastFailure)
			}
		}
		if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
			must(json.Unmarshal(a.Result.Payloads[0].Data, &counts))
			if server != nil {
				elapsed := e.EventTime.AsTime().Sub(began)
				t.Logf("%s scanned 107 records at 20 QPS in %s", side, elapsed)
				// 20 tokens initially, then 87 at 20/s. Allow clock jitter.
				if elapsed < 4*time.Second || elapsed > 30*time.Second {
					t.Fatalf("unexpected scan duration %s", elapsed)
				}
			}
		}
	}
	t.Logf("%s attempt %d SQL progress %+v", side, expectedAttempt, counts)
	pages, successes, skips := 2, 4, 101
	if staging {
		successes += 2
	}
	if crash {
		pages, successes, skips = 3, 3, 199
	}
	if baseline {
		successes, skips = 2, 101
	}
	wantErrors := 2
	if transient {
		expected := [2][2]int{{1, 1}, {0, 1}}
		successes++
		skips--
		if rustFirst {
			wantErrors++
			skips--
		} else if !baseline {
			expected[1][0] = 1
			successes++
			skips--
		}
		fault.mu.Lock()
		reads := fault.reads
		fault.mu.Unlock()
		if reads != expected {
			t.Fatalf("unexpected early and later reads %v want %v", reads, expected)
		}
		t.Logf("early and later reads by attempt %v", reads)
	}
	if !started || counts.CurrentPage != pages || counts.SuccessCount != successes || counts.SkipCount != skips || counts.ErrorCount != wantErrors || len(counts.NextPageToken) != 0 {
		t.Errorf("unexpected SQL scan or owner %v %+v", started, counts)
	}
	for _, table := range tables {
		rows, err := db.QueryContext(ctx, "SELECT branch_id FROM "+table)
		must(err)
		got := map[uuid.UUID]string{}
		for rows.Next() {
			var raw []byte
			must(rows.Scan(&raw))
			id, err := uuid.FromBytes(raw)
			must(err)
			got[id] = want[id]
		}
		must(rows.Err())
		must(rows.Close())
		if !reflect.DeepEqual(got, want) {
			for id, label := range want {
				if _, ok := got[id]; !ok {
					t.Errorf("%s lost %s", table, label)
				}
			}
			t.Fatalf("%s retained %d branches, expected %d", table, len(got), len(want))
		}
		t.Logf("%s retained %d including live, closed, young and both error records", table, len(got))
	}
	for _, r := range []client.WorkflowRun{live, closed} {
		state, err := fixture.DescribeWorkflowExecution(ctx, r.GetID(), r.GetRunID())
		must(err)
		expected := enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
		if r.GetID() == "closed" {
			expected = enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED
		}
		if state.WorkflowExecutionInfo.Status != expected {
			t.Fatal("unexpected state", r.GetID())
		}
		if staging && !proto.Equal(before[r.GetID()], read(r)) {
			t.Fatal("source history changed", r.GetID())
		}
	}
	if staging {
		t.Logf("%s scanner removed two unpublished branches and preserved both branch pairs and source histories", side)
		for deadline := terminated.Add(3 * time.Minute); ; time.Sleep(500 * time.Millisecond) {
			_, err := fixture.DescribeWorkflowExecution(ctx, closed.GetID(), closed.GetRunID())
			var missing *apierror.NotFound
			if errors.As(err, &missing) {
				break
			}
			must(err)
			if time.Now().After(deadline) {
				t.Fatal("terminated workflow still present after retention")
			}
		}
		t.Logf("retention removed terminated run after %s", time.Since(terminated))
		if imported {
			for _, r := range []client.WorkflowRun{live, closed} {
				tree := uuid.MustParse(r.GetRunID())
				branch := published[tree]
				var executions, current, trees, nodes int
				must(clusterDB.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM executions WHERE run_id=$1),
 (SELECT count(*) FROM current_executions WHERE run_id=$1),
 (SELECT count(*) FROM history_tree WHERE tree_id=$1 AND branch_id=$2),
 (SELECT count(*) FROM history_node WHERE tree_id=$1 AND branch_id=$2)`, tree[:], branch[:]).Scan(&executions, &current, &trees, &nodes))
				expected := 0
				if r.GetID() == "live" {
					expected = 1
				}
				if executions != expected || current != expected || trees != expected || nodes != expected {
					t.Fatalf("after retention %s execution=%d current=%d trees=%d nodes=%d", r.GetID(), executions, current, trees, nodes)
				}
			}
		}
		if imported {
			events := before["closed"].Events
			// Allow the full jitter window to elapse even if the first
			// deletion happened near the beginning of that window.
			deadline := events[len(events)-1].EventTime.AsTime().Add(33 * time.Second)
			select {
			case <-bounded.Done():
				t.Fatal(bounded.Err())
			case <-time.After(time.Until(deadline)):
			}
			for pass := 1; pass <= 2; pass++ {
				req := proto.Clone(expiredImport).(*historyservice.ImportWorkflowExecutionRequest)
				tree := uuid.MustParse(closed.GetRunID())
				checkRows := func(trees, nodes int) {
					t.Helper()
					var e, c, b, n int
					must(clusterDB.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM executions WHERE run_id=$1),
 (SELECT count(*) FROM current_executions WHERE run_id=$1),
 (SELECT count(*) FROM history_tree WHERE tree_id=$1),
 (SELECT count(*) FROM history_node WHERE tree_id=$1)`, tree[:]).Scan(&e, &c, &b, &n))
					if e != 0 || c != 0 || b != trees || n != nodes {
						t.Fatalf("overdue pass=%d execution=%d current=%d trees=%d nodes=%d", pass, e, c, b, n)
					}
				}
				checkRows(0, 0)
				for _, applied := range []bool{true, false} {
					stage, err := history.ImportWorkflowExecution(ctx, req)
					must(err)
					if len(stage.Token) == 0 || stage.EventsApplied != applied {
						t.Fatalf("overdue pass=%d applied=%t want=%t", pass, stage.EventsApplied, applied)
					}
					req.Token = stage.Token
					checkRows(1, len(req.HistoryBatches))
				}
				var branch []byte
				must(clusterDB.QueryRowContext(ctx, "SELECT branch_id FROM history_tree WHERE tree_id=$1", tree[:]).Scan(&branch))
				req.HistoryBatches = nil
				started := time.Now()
				commit, err := history.ImportWorkflowExecution(ctx, req)
				must(err)
				if len(commit.Token) != 0 {
					t.Fatal("overdue import did not commit")
				}
				// A timer may already have fired. Exclude older tasks from the
				// same run by matching the freshly staged branch.
				timers, err := clusterDB.QueryContext(ctx, "SELECT data FROM timer_tasks WHERE position(convert_to($1,'UTF8') IN data)>0", closed.GetRunID())
				must(err)
				found := 0
				for timers.Next() {
					var data []byte
					must(timers.Scan(&data))
					var task pb.TimerTaskInfo
					must(proto.Unmarshal(data, &task))
					if task.TaskType != serverenum.TASK_TYPE_DELETE_HISTORY_EVENT {
						continue
					}
					var token pb.HistoryBranch
					must(proto.Unmarshal(task.BranchToken, &token))
					if token.BranchId != uuid.Must(uuid.FromBytes(branch)).String() {
						continue
					}
					found++
					delay := task.VisibilityTime.AsTime().Sub(started)
					if found > 1 || delay >= 25*time.Second || task.NamespaceId != nsid || task.WorkflowId != closed.GetID() {
						t.Fatalf("unexpected overdue timer pass=%d count=%d delay=%s", pass, found, delay)
					}
					t.Logf("overdue timer pass=%d due relative to commit=%s", pass, delay)
				}
				must(timers.Err())
				must(timers.Close())
				visible := false
				for ; ; time.Sleep(100 * time.Millisecond) {
					state, err := fixture.DescribeWorkflowExecution(ctx, closed.GetID(), closed.GetRunID())
					var missing *apierror.NotFound
					if errors.As(err, &missing) {
						break
					}
					must(err)
					if state.WorkflowExecutionInfo.Status != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED || time.Since(started) >= 25*time.Second {
						t.Fatalf("overdue pass=%d status=%s elapsed=%s", pass, state.WorkflowExecutionInfo.Status, time.Since(started))
					}
					visible = true
				}
				checkRows(0, 0)
				if !proto.Equal(before["live"], read(live)) {
					t.Fatal("live history changed during overdue import")
				}
				t.Logf("overdue pass=%d visible=%t elapsed=%s duplicate stage suppressed and rows reclaimed", pass, visible, time.Since(started))
			}
		}
		for _, table := range tables {
			var n int
			tree := uuid.MustParse(closed.GetRunID())
			must(db.QueryRowContext(ctx, "SELECT count(*) FROM "+table+" WHERE tree_id=$1", tree[:]).Scan(&n))
			if n != 2 {
				t.Fatalf("%s missing pre-scan siblings after expiry", table)
			}
		}
		second, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: workflowID + "-expired", TaskQueue: queue}, "temporal-sys-history-scanner-workflow")
		must(err)
		must(second.Get(bounded, nil))
		if side == "rust" {
			must(cmd.Process.Signal(os.Interrupt))
			must(cmd.Wait())
		}
		events := cli.GetWorkflowHistory(ctx, second.GetID(), second.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var after scannerhistory.ScavengerHeartbeatDetails
		owner := ""
		for events.HasNext() {
			event, err := events.Next()
			must(err)
			if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
				owner = a.Identity
			}
			if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
				must(json.Unmarshal(a.Result.Payloads[0].Data, &after))
			}
		}
		if owner != side || after.SuccessCount != 4 || after.ErrorCount != 2 || after.SkipCount != 101 || after.CurrentPage != 2 || len(after.NextPageToken) != 0 {
			t.Fatalf("unexpected post-retention scan %s %+v", owner, after)
		}
		for id, label := range want {
			if label == "closed" || label == "stage-closed" {
				delete(want, id)
			}
		}
		for _, table := range tables {
			rows, err := db.QueryContext(ctx, "SELECT branch_id FROM "+table)
			must(err)
			seen := map[uuid.UUID]bool{}
			for rows.Next() {
				var raw []byte
				must(rows.Scan(&raw))
				id, err := uuid.FromBytes(raw)
				must(err)
				if seen[id] || want[id] == "" {
					t.Fatalf("%s unexpected survivor %s", table, id)
				}
				seen[id] = true
			}
			must(rows.Err())
			must(rows.Close())
			if len(seen) != len(want) || len(seen) != 105 {
				t.Fatalf("%s retained %d records after expiry", table, len(seen))
			}
		}
		state, err := fixture.DescribeWorkflowExecution(ctx, live.GetID(), live.GetRunID())
		must(err)
		if state.WorkflowExecutionInfo.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING || !proto.Equal(before[live.GetID()], read(live)) {
			t.Fatal("live workflow changed across retention")
		}
		t.Logf("%s reclaimed both expired siblings and preserved live pair and history %+v", owner, after)
		return // The job owns this disposable inventory. No manual deletion.
	}
	// Reset only the verified isolated records from this trial.
	for _, table := range tables {
		result, err := db.ExecContext(ctx, "DELETE FROM "+table)
		must(err)
		n, err := result.RowsAffected()
		must(err)
		if n != int64(len(want)) {
			t.Fatal("inventory changed during cleanup")
		}
	}
}
