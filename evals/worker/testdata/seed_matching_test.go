package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	clock "go.temporal.io/server/api/clock/v1"
	m "go.temporal.io/server/api/matchingservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The test goroutine forwards each call and verifies SQL before releasing its reply.
type seedCall struct {
	ctx   context.Context
	req   *m.ApplyTaskQueueUserDataReplicationEventRequest
	reply chan *m.ApplyTaskQueueUserDataReplicationEventResponse
}
type seedProxy struct {
	m.UnimplementedMatchingServiceServer
	calls chan seedCall
}

func (p *seedProxy) ApplyTaskQueueUserDataReplicationEvent(ctx context.Context, req *m.ApplyTaskQueueUserDataReplicationEventRequest) (*m.ApplyTaskQueueUserDataReplicationEventResponse, error) {
	call := seedCall{ctx, req, make(chan *m.ApplyTaskQueueUserDataReplicationEventResponse, 1)}
	select {
	case p.calls <- call:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case reply := <-call.reply:
		return reply, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestSeedMatchingReplay(t *testing.T) {
	kind := os.Getenv("GLOBAL_KIND")
	require.Contains(t, []string{cluster.Go, cluster.Rust}, kind)
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_glive_" + kind, "VISIBILITY_DBNAME": "temporal_visibility_glive_" + kind} {
		require.Equal(t, v, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	dir := os.Getenv("RESULTS")
	if seedRoutingScope() {
		t.Setenv("DYNAMIC_CONFIG", "config/build-handoff.yaml")
	}
	env, err := serverEnvironment()
	require.NoError(t, err)
	port := "5432"
	scope := os.Getenv("SEED_SCOPE")
	if scope == "recovery" || scope == "durable" || scope == "conflict" || (scope == "concurrent" || seedRoutingScope()) {
		port = "55432"
		env = append(env, "DB_PORT="+port)
	}
	old := cluster.Services
	defer func() { cluster.Services = old }()
	cluster.Services = []string{"matching", "history", "frontend"}
	services := map[string][]string{}
	var held <-chan string
	if scope == "lost" || scope == "durable" || scope == "conflict" || (scope == "concurrent" || seedRoutingScope()) {
		port, hit, stop := seedSQLFault(t, ctx, true, "evals-matching-d-update", port)
		defer stop()
		held = hit
		services["matching"] = []string{"DB_PORT=" + port}
	}
	c, err := cluster.Start(ctx, cluster.Config{ServiceEnv: services, Impl: map[string]string{"matching": kind, "history": cluster.Go, "frontend": cluster.Go}, Env: env, LogDir: dir, Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	require.NoError(t, err)
	defer c.Kill()
	path, err := verifiedExecutable(c.PIDs()["matching"], kind)
	require.NoError(t, err)
	t.Log(path)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress})
	require.NoError(t, err)
	defer cli.Close()
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	matching := m.NewMatchingServiceClient(conn)
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:"+port+"/temporal_glive_"+kind+"?sslmode=disable")
	require.NoError(t, err)
	defer func() { db.Close(ctx) }()
	trace, err := os.Create(filepath.Join(dir, "trace"))
	require.NoError(t, err)
	defer trace.Close()
	listener, err := net.Listen("tcp4", "127.0.0.1:17435")
	require.NoError(t, err)
	proxy := &seedProxy{calls: make(chan seedCall)}
	server := grpc.NewServer()
	m.RegisterMatchingServiceServer(server, proxy)
	defer server.Stop()
	go server.Serve(listener)
	type scenario struct {
		order                 string
		first                 int
		mode, starter, source string
	}
	runs := []scenario{{order: "abcde", first: 6}, {order: "abcdde", first: 21}}
	owner := kind
	modes := []string{"pre", "post"}
	if scope == "durable" || scope == "open" || scope == "update" || scope == "lost" || scope == "recovery" {
		modes = []string{scope}
	}
	if scope == "conflict" {
		modes = []string{"same", "mixed"}
	}
	if scope == "concurrent" || seedRoutingScope() {
		modes = []string{"stalesame", "freshsame", "stale", "fresh"}
	}
	for _, source := range []string{"go", "rust"} {
		for _, mode := range modes {
			for _, starter := range []string{"go", "rust"} {
				runs = append(runs, scenario{order: "abcdabcde", mode: mode, starter: starter, source: source})
			}
		}
	}
	for _, run := range runs {
		ns := "evals-migration-" + uuid.NewString()
		_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		require.NoError(t, err)
		desc, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
		require.NoError(t, err)
		id := desc.NamespaceInfo.Id
		key := uuid.MustParse(id)
		require.Eventually(t, func() bool {
			_, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns})
			return err == nil
		}, 45*time.Second, 200*time.Millisecond)
		versions := map[string]int64{}
		var prior *p.TaskQueueUserData
		concurrent := (scope == "concurrent" || seedRoutingScope()) && run.mode != ""
		conflict := concurrent || run.mode == "same" || run.mode == "mixed"
		var winner *p.TaskQueueUserData
		lostReply := conflict || run.mode == "lost" || run.mode == "durable"
		restartMatching := lostReply || run.mode == "recovery"
		if run.mode == "update" || restartMatching {
			prior = priorSeedD(t, ctx, matching, id)
			versions["migration-seed-d"] = 2
		}
		label := run.source + "-" + run.mode + "-" + run.starter
		live := run.mode != ""
		caseDir := filepath.Join(dir, "source-"+run.source)
		var driverEnv []string
		done := make(chan error, 1)
		if live {
			require.NoError(t, os.MkdirAll(caseDir, 0755))
			cmd := exec.CommandContext(ctx, "python3", "worker/testdata/seed_restart.py")
			cmd.Env = append(os.Environ(), "MODE="+run.mode, "STARTER="+run.starter, "SOURCE_ADMIN="+run.source, "RESULTS="+caseDir)
			driverEnv = cmd.Env
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			require.NoError(t, cmd.Start())
			go func() { done <- cmd.Wait() }()
		}
		for step, ch := range run.order {
			var call seedCall
			req := new(m.ApplyTaskQueueUserDataReplicationEventRequest)
			if live {
				select {
				case call = <-proxy.calls:
					req = proto.Clone(call.req).(*m.ApplyTaskQueueUserDataReplicationEventRequest)
				case err := <-done:
					t.Fatalf("%s stopped before step %d: %v", label, step, err)
				case <-time.After(95 * time.Second):
					t.Fatalf("%s missing step %d", label, step)
				}
			} else {
				raw, err := os.ReadFile(filepath.Join(filepath.Dir(dir), fmt.Sprintf("%s-%d.pb", kind, run.first+step)))
				require.NoError(t, err)
				require.NoError(t, proto.Unmarshal(raw, req))
			}
			require.Equal(t, "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01", req.NamespaceId)
			req.NamespaceId = id
			q := "migration-seed-" + string(ch)
			require.Equal(t, q, req.TaskQueue)
			i := int64(ch - 'a')
			want := &p.TaskQueueUserData{Clock: &clock.HybridLogicalClock{WallClock: 100 + i, Version: int32(i + 1), ClusterId: 1}}
			if seedRoutingScope() && live && ch == 'd' {
				want = seedRoute(false)
			}
			require.True(t, proto.Equal(want, req.UserData), req.UserData.String())
			interrupt := func() {
				marker := filepath.Join(caseDir, run.mode+"-"+run.starter+"-first.ready")
				require.NoError(t, os.WriteFile(marker, []byte("blocked D"), 0600))
				select {
				case <-call.ctx.Done():
				case <-time.After(15 * time.Second):
					t.Fatal("first Worker did not disconnect")
				}
			}
			if step == 3 && lostReply {
				owner, db = loseSeedCommit(t, ctx, c, db, matching, req, driverEnv, owner, prior, held, strings.HasSuffix(run.mode, "same"), interrupt)
				versions[q] = 3
				_, err = fmt.Fprintf(trace, "%s D committed, reply withheld, replacement sql=3 cache=3 clock=103/4/1\n", label)
				require.NoError(t, err)
				if conflict && !concurrent {
					winner = applyNewerSeedD(t, ctx, db, matching, req, driverEnv)
					versions[q] = 4
				}
				require.NoError(t, os.WriteFile(filepath.Join(caseDir, run.mode+"-"+run.starter+".replaced"), []byte(owner), 0600))
				continue
			}
			if live && step == 3 && (run.mode == "open" || run.mode == "update" || run.mode == "recovery") {
				owner, db = crashSeedWriter(t, ctx, c, db, matching, req, driverEnv, owner, prior, interrupt)
				recovered := "ABC"
				if prior != nil {
					recovered = "ABC and prior D v2 clock=92/8/2"
				}
				_, err = fmt.Fprintf(trace, "%s D transaction aborted, %s recovered\n", label, recovered)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(caseDir, run.mode+"-"+run.starter+".replaced"), []byte(owner), 0600))
				continue
			}
			if live && step == 3 && run.mode == "pre" {
				var rows int
				require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM task_queue_user_data WHERE namespace_id=$1 AND task_queue_name=$2", key[:], q).Scan(&rows))
				require.Zero(t, rows)
				_, err = fmt.Fprintf(trace, "%s D absent before forward\n", label)
				require.NoError(t, err)
				interrupt()
				continue
			}
			// Validate the original stale request above before selecting the expected stored value.
			if ch == 'd' && winner != nil {
				want = winner
			}
			var response *m.ApplyTaskQueueUserDataReplicationEventResponse
			if concurrent && step == 7 {
				pid := c.PIDs()["matching"]
				response, winner = raceSeedD(t, ctx, db, req, driverEnv, strings.HasPrefix(run.mode, "fresh"))
				require.Equal(t, pid, c.PIDs()["matching"])
				want = winner
				versions[q]++
			} else {
				response, err = matching.ApplyTaskQueueUserDataReplicationEvent(ctx, req)
				require.NoError(t, err)
			}
			versions[q]++
			got, err := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
			require.NoError(t, err)
			var version int64
			var data []byte
			require.NoError(t, db.QueryRow(ctx, "SELECT version,data FROM task_queue_user_data WHERE namespace_id=$1 AND task_queue_name=$2", key[:], q).Scan(&version, &data))
			stored := new(p.TaskQueueUserData)
			require.NoError(t, proto.Unmarshal(data, stored))
			_, err = fmt.Fprintf(trace, "%s %d %s sql=%d cache=%d clock=%d/%d/%d\n", label+"-"+run.order, step, q, version, got.GetUserData().GetVersion(), stored.GetClock().GetWallClock(), stored.GetClock().GetVersion(), stored.GetClock().GetClusterId())
			require.NoError(t, err)
			require.Equal(t, versions[q], version)
			require.Equal(t, version, got.GetUserData().GetVersion())
			require.True(t, proto.Equal(want, stored), stored.String())
			require.True(t, proto.Equal(want, got.GetUserData().GetData()))
			if live {
				if step == 3 {
					interrupt()
				} else {
					call.reply <- response
				}
			}
		}
		if live {
			select {
			case err := <-done:
				require.NoError(t, err)
			case extra := <-proxy.calls:
				t.Fatalf("unexpected redelivery %s", extra.req.TaskQueue)
			case <-time.After(90 * time.Second):
				t.Fatal("restart driver timeout")
			}
		}
		if restartMatching {
			previous := c.PIDs()["matching"]
			require.NoError(t, c.CrashService("matching"))
			require.NoError(t, c.StartMatchingReplacement(ctx, owner, previous))
		}
		rows, err := db.Query(ctx, "SELECT task_queue_name,version,data FROM task_queue_user_data WHERE namespace_id=$1", key[:])
		require.NoError(t, err)
		final := map[string]int64{}
		for rows.Next() {
			var q string
			var v int64
			var raw []byte
			require.NoError(t, rows.Scan(&q, &v, &raw))
			var data p.TaskQueueUserData
			require.NoError(t, proto.Unmarshal(raw, &data))
			i := int64(q[len(q)-1] - 'a')
			expectedData := &p.TaskQueueUserData{Clock: &clock.HybridLogicalClock{WallClock: 100 + i, Version: int32(i + 1), ClusterId: 1}}
			if q == "migration-seed-d" && winner != nil {
				expectedData = winner
			}
			require.True(t, proto.Equal(expectedData, &data), data.String())
			if restartMatching {
				got, err := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW}, grpc.WaitForReady(true))
				require.NoError(t, err)
				require.Equal(t, v, got.GetUserData().GetVersion())
				require.True(t, proto.Equal(&data, got.GetUserData().GetData()))
			}
			final[q] = v
		}
		require.NoError(t, rows.Err())
		require.Equal(t, versions, final)
		if prior != nil {
			got, err := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: "migration-seed-d", TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW}, grpc.WaitForReady(true))
			require.NoError(t, err)
			expected := int64(3)
			if lostReply {
				expected = 4
			}
			if conflict {
				expected = 5
				require.NotNil(t, winner)
			}
			require.Equal(t, expected, final["migration-seed-d"])
			require.Equal(t, final["migration-seed-d"], got.GetUserData().GetVersion())
			if restartMatching {
				t.Logf("%s final Matching restart D sql=%d cache=%d", label, expected, got.GetUserData().GetVersion())
			}
			if winner == nil {
				winner = &p.TaskQueueUserData{Clock: &clock.HybridLogicalClock{WallClock: 103, Version: 4, ClusterId: 1}}
			}
			require.True(t, proto.Equal(winner, got.GetUserData().GetData()))
			if seedRoutingScope() {
				route := winner.GetPerType()[int32(enums.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()["seed-fleet"].GetRoutingConfig()
				build := route.GetCurrentDeploymentVersion().GetBuildId()
				t.Logf("%s recovered route=%s revision=%d clock=%d", label, build, route.GetRevisionNumber(), winner.GetClock().GetWallClock())
				verifySeedRoute(t, ctx, cli.WorkflowService(), ns, build)
				if scope == "opposed" {
					_, err = fmt.Fprintf(trace, "%s delivered=%s revision=%d\n", label, build, route.GetRevisionNumber())
					require.NoError(t, err)
				}
			}
		}
	}
	var n int
	require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM queue WHERE queue_type=1").Scan(&n))
	require.Zero(t, n)
}

// The replacement Worker is gated until a distinct, newer replication event
// has succeeded through Matching and been observed separately in SQL and cache.
func applyNewerSeedD(t *testing.T, ctx context.Context, db *pgx.Conn, matching m.MatchingServiceClient, stale *m.ApplyTaskQueueUserDataReplicationEventRequest, env []string) *p.TaskQueueUserData {
	t.Helper()
	winner := newerSeedPayload()
	_, err := matching.ApplyTaskQueueUserDataReplicationEvent(ctx, &m.ApplyTaskQueueUserDataReplicationEventRequest{NamespaceId: stale.NamespaceId, TaskQueue: stale.TaskQueue, UserData: winner})
	require.NoError(t, err)
	key := uuid.MustParse(stale.NamespaceId)
	var raw []byte
	var version int64
	require.NoError(t, db.QueryRow(ctx, `SELECT version,data FROM task_queue_user_data WHERE namespace_id=$1 AND task_queue_name=$2`, key[:], stale.TaskQueue).Scan(&version, &raw))
	require.EqualValues(t, 4, version)
	var stored p.TaskQueueUserData
	require.NoError(t, proto.Unmarshal(raw, &stored))
	require.True(t, proto.Equal(winner, &stored), stored.String())
	got, err := matching.GetTaskQueueUserData(ctx, &m.GetTaskQueueUserDataRequest{NamespaceId: stale.NamespaceId, TaskQueue: stale.TaskQueue, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
	require.NoError(t, err)
	require.Equal(t, version, got.GetUserData().GetVersion())
	require.True(t, proto.Equal(winner, got.GetUserData().GetData()))
	probe := exec.CommandContext(ctx, os.Getenv("ADMIN_TEST"), "-test.v", "-test.run=^TestSeedAdminPostgres$")
	probe.Env = append(env, "FETCH=newer")
	probe.Stdout = os.Stdout
	probe.Stderr = os.Stderr
	require.NoError(t, probe.Run())
	t.Log("newer D sql=4 cache=4 clock=110/1/2 assignment=seed-newer")
	return winner
}

func newerSeedPayload() *p.TaskQueueUserData {
	stamp := &clock.HybridLogicalClock{WallClock: 110, Version: 1, ClusterId: 2}
	return &p.TaskQueueUserData{Clock: stamp, VersioningData: &p.VersioningData{AssignmentRules: []*p.AssignmentRule{{Rule: &tq.BuildIdAssignmentRule{TargetBuildId: "seed-newer"}, CreateTimestamp: stamp}}}}
}

// Observe the two client sends on one connection without treating goroutine
// scheduling as evidence that a second RPC has entered the transport.
type seedSends chan struct{}

func (s seedSends) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (s seedSends) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (s seedSends) HandleConn(context.Context, stats.ConnStats)                       {}
func (s seedSends) HandleRPC(_ context.Context, e stats.RPCStats) {
	if _, ok := e.(*stats.OutPayload); ok {
		s <- struct{}{}
	}
}

func raceSeedD(t *testing.T, parent context.Context, db *pgx.Conn, stale *m.ApplyTaskQueueUserDataReplicationEventRequest, env []string, freshFirst bool) (*m.ApplyTaskQueueUserDataReplicationEventResponse, *p.TaskQueueUserData) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	key := uuid.MustParse(stale.NamespaceId)
	require.Equal(t, "migration-seed-d", stale.TaskQueue)
	_, err := db.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION seed_order() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 PERFORM pg_advisory_xact_lock(8274, NEW.version::integer);
 RETURN NEW;
 END $$;
 CREATE TRIGGER seed_order AFTER UPDATE ON task_queue_user_data FOR EACH ROW
 WHEN (NEW.namespace_id=decode('%x','hex') AND NEW.task_queue_name='migration-seed-d' AND NEW.version IN (4,5))
 EXECUTE FUNCTION seed_order();
 SELECT pg_advisory_lock(8274,4),pg_advisory_lock(8274,5);`, key[:]))
	require.NoError(t, err)
	sends := make(seedSends, 4)
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(sends))
	require.NoError(t, err)
	defer conn.Close()
	client := m.NewMatchingServiceClient(conn)
	winner := newerSeedPayload()
	if seedRoutingScope() {
		winner = seedRoute(true)
	}
	incoming := winner
	firstStored := stale.UserData
	if os.Getenv("SEED_SCOPE") == "opposed" {
		// Green has a higher deployment revision but an older parent clock.
		// An equal-clock replay of blue replaces the entire merged snapshot.
		incoming = seedRoute(true)
		incoming.Clock.WallClock = 100
		merged := seedRoute(true)
		merged.Clock = seedRoute(false).Clock
		winner = merged
		if freshFirst {
			firstStored = merged
			winner = seedRoute(false)
		}
	} else if freshFirst {
		firstStored = incoming
	}
	fresh := &m.ApplyTaskQueueUserDataReplicationEventRequest{NamespaceId: stale.NamespaceId, TaskQueue: stale.TaskQueue, UserData: incoming}
	first, second := stale, fresh
	if freshFirst {
		first, second = fresh, stale
	}
	type result struct {
		response *m.ApplyTaskQueueUserDataReplicationEventResponse
		err      error
	}
	launch := func(req *m.ApplyTaskQueueUserDataReplicationEventRequest) <-chan result {
		done := make(chan result, 1)
		go func() { r, e := client.ApplyTaskQueueUserDataReplicationEvent(ctx, req); done <- result{r, e} }()
		select {
		case <-sends:
		case r := <-done:
			t.Fatalf("early RPC completion: %v", r.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return done
	}
	blocked := func(version int) {
		require.Eventually(t, func() bool {
			var count int
			return db.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=8274 AND objid=$1::integer::oid AND objsubid=2 AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`, version).Scan(&count) == nil && count == 1
		}, 5*time.Second, 10*time.Millisecond)
	}
	verify := func(version int64, want *p.TaskQueueUserData, stage string) {
		var raw []byte
		var v int64
		require.NoError(t, db.QueryRow(ctx, `SELECT version,data FROM task_queue_user_data WHERE namespace_id=$1 AND task_queue_name=$2`, key[:], stale.TaskQueue).Scan(&v, &raw))
		require.Equal(t, version, v)
		var stored p.TaskQueueUserData
		require.NoError(t, proto.Unmarshal(raw, &stored))
		require.True(t, proto.Equal(want, &stored), stored.String())
		probe := exec.CommandContext(ctx, os.Getenv("ADMIN_TEST"), "-test.v", "-test.run=^TestSeedAdminPostgres$")
		probe.Env = append(env, "FETCH="+stage)
		probe.Stdout = os.Stdout
		probe.Stderr = os.Stderr
		require.NoError(t, probe.Run())
	}
	unlock := func(v int) {
		var ok bool
		require.NoError(t, db.QueryRow(ctx, "SELECT pg_advisory_unlock(8274,$1)", v).Scan(&ok))
		require.True(t, ok)
	}
	a := launch(first)
	blocked(4)
	b := launch(second)
	verify(3, stale.UserData, "overlap")
	select {
	case r := <-a:
		t.Fatalf("first returned before release: %v", r.err)
	case r := <-b:
		t.Fatalf("second returned before release: %v", r.err)
	default:
	}
	unlock(4)
	blocked(5)
	verify(4, firstStored, "firstcommit")
	t.Logf("overlapping D first committed clock=%d second input clock=%d first input clock=%d", firstStored.Clock.WallClock, second.UserData.Clock.WallClock, first.UserData.Clock.WallClock)
	unlock(5)
	ra, rb := <-a, <-b
	require.NoError(t, ra.err)
	require.NoError(t, rb.err)
	_, err = db.Exec(ctx, "DROP TRIGGER seed_order ON task_queue_user_data; DROP FUNCTION seed_order()")
	require.NoError(t, err)
	if freshFirst {
		return rb.response, winner
	}
	return ra.response, winner
}

// No version override or worker service. Only private pollers can take the
// first workflow task in this freshly registered namespace.
func verifySeedRoute(t *testing.T, parent context.Context, svc ws.WorkflowServiceClient, ns, expected string) {
	t.Helper()
	require.True(t, strings.HasPrefix(ns, "evals-migration-"))
	ctx, cancel := context.WithTimeout(parent, 35*time.Second)
	defer cancel()
	const q = "migration-seed-d"
	id := uuid.NewString()
	run, err := svc.StartWorkflowExecution(ctx, &ws.StartWorkflowExecutionRequest{Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(), WorkflowType: &common.WorkflowType{Name: "seed-routing"}, TaskQueue: &tq.TaskQueue{Name: q}, WorkflowTaskTimeout: durationpb.New(30 * time.Second)})
	require.NoError(t, err)
	type result struct {
		build string
		task  *ws.PollWorkflowTaskQueueResponse
		err   error
	}
	results := make(chan result, 2)
	polls, stop := context.WithCancel(ctx)
	defer stop()
	// A restored blue-only snapshot has no green member. Avoid registering a
	// missing deployment version by polling only existing members.
	builds := []string{"blue", "green"}
	if expected == "blue" {
		builds = builds[:1]
	}
	for _, build := range builds {
		go func(build string) {
			task, err := svc.PollWorkflowTaskQueue(polls, &ws.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: &tq.TaskQueue{Name: q, Kind: enums.TASK_QUEUE_KIND_NORMAL}, Identity: "seed-" + build, DeploymentOptions: &deployment.WorkerDeploymentOptions{DeploymentName: "seed-fleet", BuildId: build, WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED}})
			results <- result{build, task, err}
		}(build)
	}
	got := <-results
	require.NoError(t, got.err)
	require.Equal(t, expected, got.build)
	require.NotEmpty(t, got.task.GetTaskToken())
	require.Equal(t, id, got.task.GetWorkflowExecution().GetWorkflowId())
	require.Equal(t, run.GetRunId(), got.task.GetWorkflowExecution().GetRunId())
	stop()
	if len(builds) == 2 {
		other := <-results
		require.Equal(t, "blue", other.build)
		require.Empty(t, other.task.GetTaskToken())
	}
	_, err = svc.TerminateWorkflowExecution(ctx, &ws.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: got.task.WorkflowExecution, Reason: "private route verified"})
	require.NoError(t, err)
	t.Logf("private workflow delivered to %s after restart namespace=%s run=%s", got.build, ns, run.RunId)
}
