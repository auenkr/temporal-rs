package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	op "go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	details "go.temporal.io/server/api/errordetails/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	historyclient "go.temporal.io/server/client/history"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership/static"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func importCapture(t *testing.T, ctx context.Context, side, method, address string, pids func() map[string]int) (historyservice.HistoryServiceClient, func()) {
	t.Helper()
	dir := filepath.Join(os.Getenv("RESULTS"), "global-direct", method)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(os.MkdirAll(dir, 0700))
	proof := func(phase string) {
		raw, err := json.Marshal(pids())
		check(err)
		script := filepath.Join(os.Getenv("GITHUB_WORKSPACE"), "evals/scripts/history-import-proof.py")
		cmd := exec.CommandContext(ctx, "python3", script, phase, method, side, string(raw))
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		check(cmd.Run())
	}
	proof("before")
	file, err := os.Create(filepath.Join(dir, "calls.jsonl"))
	check(err)
	t.Cleanup(func() { file.Close() })
	trace := json.NewEncoder(file)
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(func(ctx context.Context, path string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		var remote peer.Peer
		err := invoke(ctx, path, req, reply, cc, append(opts, grpc.Peer(&remote))...)
		if remote.Addr == nil || remote.Addr.String() != address || path != "/temporal.server.api.historyservice.v1.HistoryService/"+method {
			return fmt.Errorf("unexpected direct call %s peer %v", path, remote.Addr)
		}
		check(trace.Encode(map[string]string{"method": path, "peer": remote.Addr.String(), "code": status.Code(err).String(), "message": status.Convert(err).Message()}))
		return err
	}))
	check(err)
	t.Cleanup(func() { conn.Close() })
	return historyservice.NewHistoryServiceClient(conn), func() {
		check(file.Close())
		proof("after")
	}
}

func TestHistoryImport(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "history_import" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	first, second := os.Getenv("FIRST"), os.Getenv("SECOND")
	environment, err := serverEnvironment()
	check(err)
	template, err := os.ReadFile("../../../rust/crates/temporal-config/src/config_template_embedded.yaml")
	check(err)
	config := filepath.Join(t.TempDir(), "global.yaml")
	check(os.WriteFile(config, []byte(strings.Replace(string(template), "enableGlobalNamespace: false", "enableGlobalNamespace: true", 1)), 0600))
	environment = append(environment, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+config)
	impl := map[string]string{"matching": cluster.Go, "worker": cluster.Go, "frontend": cluster.Go, "history": first}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: environment, LogDir: os.Getenv("RESULTS")})
	check(err)
	defer servers.Kill()
	frontend, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer frontend.Close()
	service := wf.NewWorkflowServiceClient(frontend)
	name := "import-" + uuid.NewString()
	_, err = service.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: name, IsGlobalNamespace: true, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	check(err)
	namespace, err := service.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	check(err)
	ns := namespace.NamespaceInfo.Id
	id := uuid.NewString()
	start, err := service.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{Namespace: name, WorkflowId: id, WorkflowType: &commonpb.WorkflowType{Name: "import"}, TaskQueue: &taskqueuepb.TaskQueue{Name: id}, RequestId: id})
	check(err)
	source := &commonpb.WorkflowExecution{WorkflowId: id, RunId: start.RunId}
	defaults := os.Getenv("DEFAULT_IMPORT") == "true"
	automatic := defaults || os.Getenv("AUTO_IMPORT") == "true"
	inFlight := automatic || os.Getenv("TRANSFER_IMPORT") == "true"
	multi := inFlight || os.Getenv("MULTI_IMPORT") == "true"
	concurrent := multi || os.Getenv("CONCURRENT_IMPORT") == "true"
	var mode string
	for _, selector := range []string{"IMPORT_HANDLER_CRASH", "IMPORT_MANUAL_ROLLBACK", "IMPORT_NATURAL_ROLLBACK", "IMPORT_PENDING_ROLLBACK"} {
		if os.Getenv(selector) == "true" {
			if mode != "" {
				t.Fatalf("conflicting import rollback controls: %s and %s", mode, selector)
			}
			mode = selector
		}
	}
	handlerCrash := mode != ""
	lost := os.Getenv("LOST_IMPORT_RESPONSE") == "true"
	successorCommit := os.Getenv("IMPORT_SUCCESSOR_COMMIT") == "true"
	if successorCommit && (first == second || concurrent || handlerCrash || lost || os.Getenv("INTERRUPTED_IMPORT") == "true" || os.Getenv("MIXED_IMPORT") == "true") {
		t.Fatal("successor commit requires an isolated cross-implementation run")
	}
	lostCommit := os.Getenv("LOST_IMPORT_COMMIT") == "true"
	if lostCommit && (concurrent || os.Getenv("MIXED_IMPORT") == "true" || handlerCrash || lost || successorCommit || os.Getenv("INTERRUPTED_IMPORT") == "true") {
		t.Fatal("lost commit requires an isolated run")
	}
	interrupted := concurrent || handlerCrash || lost || lostCommit || successorCommit || os.Getenv("INTERRUPTED_IMPORT") == "true"
	if interrupted {
		for _, signal := range []string{"before-crash", "after-resume"} {
			_, err := service.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{Namespace: name, WorkflowExecution: source, SignalName: signal, RequestId: uuid.NewString()})
			check(err)
		}
	}
	_, err = service.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: source, Reason: "import"})
	check(err)
	connect := func(side string, extra ...grpc.DialOption) historyservice.HistoryServiceClient {
		connectedPID := servers.PIDs()["history"]
		options := append(extra, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			var remote peer.Peer
			err := invoke(ctx, method, req, reply, cc, append(opts, grpc.Peer(&remote))...)
			if remote.Addr == nil || remote.Addr.String() != "127.0.0.1:7234" {
				return fmt.Errorf("wrong peer %v: %w", remote.Addr, err)
			}
			t.Log(side, connectedPID, remote.Addr, method, status.Code(err), status.Convert(err).Message())
			return err
		}))
		conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", options...)
		check(err)
		t.Cleanup(func() { conn.Close() })
		return historyservice.NewHistoryServiceClient(conn)
	}
	host := connect(first)
	readThrough := func(execution *commonpb.WorkflowExecution, end, version int64) *adminservice.GetWorkflowExecutionRawHistoryResponse {
		query := &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: execution, StartEventId: 1, EndEventId: end, EndEventVersion: version, MaximumPageSize: 100}}
		result, err := host.GetWorkflowExecutionRawHistory(ctx, query)
		check(err)
		for len(result.Response.NextPageToken) != 0 {
			query.Request.NextPageToken = result.Response.NextPageToken
			page, err := host.GetWorkflowExecutionRawHistory(ctx, query)
			check(err)
			result.Response.HistoryBatches = append(result.Response.HistoryBatches, page.Response.HistoryBatches...)
			result.Response.HistoryNodeIds = append(result.Response.HistoryNodeIds, page.Response.HistoryNodeIds...)
			result.Response.NextPageToken = page.Response.NextPageToken
		}
		return result.Response
	}
	read := func(execution *commonpb.WorkflowExecution) *adminservice.GetWorkflowExecutionRawHistoryResponse {
		return readThrough(execution, 0, 0)
	}
	raw := read(source)
	if !interrupted && len(raw.HistoryBatches) != 2 {
		t.Fatalf("unexpected source: %v", raw)
	}
	target := &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()}
	var survivor historyservice.HistoryServiceClient
	var shardID int32
	var transfer func()
	if multi {
		other, err := servers.StartImportPeer(second)
		check(err)
		defer other.Kill()
		pid := other.PIDs()["history"]
		if pid == servers.PIDs()["history"] || pid == 0 {
			t.Fatal("missing distinct History peer")
		}
		conn, err := grpc.NewClient("passthrough:///127.0.0.1:7334", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		check(err)
		defer conn.Close()
		survivor = historyservice.NewHistoryServiceClient(conn)
		admin := adminservice.NewAdminServiceClient(frontend)
		wait := func(count int32) {
			t.Helper()
			probe, cancel := context.WithTimeout(ctx, 90*time.Second)
			defer cancel()
			for probe.Err() == nil {
				info, err := admin.DescribeCluster(probe, &adminservice.DescribeClusterRequest{})
				check(err)
				for _, ring := range info.GetMembershipInfo().GetRings() {
					if ring.Role != "history" || ring.MemberCount != count {
						continue
					}
					health, err := healthpb.NewHealthClient(conn).Check(probe, &healthpb.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.HistoryService"})
					if err != nil || health.Status != healthpb.HealthCheckResponse_SERVING {
						continue
					}
					for id := int32(1); id <= 4; id++ {
						if count == 1 && id != shardID {
							continue
						}
						q := &historyservice.DescribeHistoryHostRequest{ShardId: id}
						peerHost, peerErr := survivor.DescribeHistoryHost(probe, q)
						if count == 2 {
							if status.Code(peerErr) != codes.Aborted {
								continue
							}
							owner, err := host.DescribeHistoryHost(probe, q)
							if err != nil || owner.Address != "127.0.0.1:7234" || !slices.Contains(owner.ShardIds, id) {
								continue
							}
							shardID = id
						} else if peerErr != nil || peerHost.Address != "127.0.0.1:7334" || !slices.Contains(peerHost.ShardIds, id) {
							continue
						}
						t.Logf("History members=%v survivor pid=%d shard=%d", ring.Members, pid, id)
						return
					}
				}
				time.Sleep(250 * time.Millisecond)
			}
			t.Fatalf("History ownership did not converge, members wanted %d", count)
		}
		wait(2)
		for common.WorkflowIDToHistoryShard(ns, target.WorkflowId, 4) != shardID {
			target.WorkflowId = uuid.NewString()
		}
		transfer = func() {
			check(servers.CrashService("history"))
			wait(1)
			if other.PIDs()["history"] != pid {
				t.Fatal("survivor changed")
			}
			if !automatic {
				host = survivor
			}
		}
	}
	request := &historyservice.ImportWorkflowExecutionRequest{NamespaceId: ns, Execution: target, VersionHistory: raw.VersionHistory}
	if _, err := host.ImportWorkflowExecution(ctx, request); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "ImportWorkflowExecution cannot import empty history events" {
		t.Fatalf("empty import: %v", err)
	}
	database := "history_import"
	verify := func(want string) {
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT (SELECT count(*) FROM executions WHERE run_id=uuid_send(:'rid'::uuid)),(SELECT count(*) FROM history_node WHERE tree_id=uuid_send(:'rid'::uuid));`)
		output, err := cmd.CombinedOutput()
		check(err)
		if strings.TrimSpace(string(output)) != want {
			t.Fatalf("execution|nodes: want %s got %s", want, output)
		}
	}
	if interrupted {
		if len(raw.HistoryBatches) != 4 || fmt.Sprint(raw.HistoryNodeIds) != "[1 3 4 5]" {
			t.Fatalf("unexpected source nodes %v", raw.HistoryNodeIds)
		}
		crash := func(side string) {
			t.Helper()
			pid := servers.PIDs()["history"]
			check(servers.CrashService("history"))
			check(servers.StartStoppedHistory(ctx, side))
			if servers.PIDs()["history"] == pid {
				t.Fatal("History PID unchanged")
			}
			host = connect(side)
		}
		acceptStage := func(lo, hi int, applied bool, next int64, rows string, resp *historyservice.ImportWorkflowExecutionResponse) *historyspb.VersionHistories {
			t.Helper()
			var token struct {
				MutableStateRow []byte
				DBRecordVersion int64
				DBHistorySize   int64
				ExistsInDB      bool
			}
			check(json.Unmarshal(resp.Token, &token))
			state := &persistencepb.WorkflowMutableState{}
			check(proto.Unmarshal(token.MutableStateRow, state))
			if resp.EventsApplied != applied || token.ExistsInDB || token.DBRecordVersion != 1 || token.DBHistorySize != 0 || state.NextEventId != next || state.GetExecutionState().GetRunId() != target.RunId {
				t.Fatalf("bad stage [%d,%d) applied=%t next=%d", lo, hi, resp.EventsApplied, state.NextEventId)
			}
			verify(rows)
			t.Logf("stage [%d,%d) applied=%t next=%d execution|nodes=%s", lo, hi, applied, next, rows)
			request.Token = resp.Token
			return state.ExecutionInfo.VersionHistories
		}
		stage := func(lo, hi int, applied bool, next int64, rows string) *historyspb.VersionHistories {
			t.Helper()
			request.HistoryBatches = raw.HistoryBatches[lo:hi]
			resp, err := host.ImportWorkflowExecution(ctx, request)
			check(err)
			return acceptStage(lo, hi, applied, next, rows, resp)
		}
		stage(0, 2, true, 4, "0|2")
		if concurrent || handlerCrash || lost || lostCommit {
			drop := func(rows string, applied bool) {
				t.Helper()
				old := bytes.Clone(request.Token)
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				check(err)
				relay := &importRelay{incoming: make(chan *historyservice.ImportWorkflowExecutionRequest)}
				server := grpc.NewServer()
				historyservice.RegisterHistoryServiceServer(server, relay)
				defer server.Stop()
				go server.Serve(listener)
				conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
				check(err)
				defer conn.Close()
				attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				done := make(chan error, 1)
				go func() {
					resp, err := historyservice.NewHistoryServiceClient(conn).ImportWorkflowExecution(attempt, request)
					if resp != nil {
						err = fmt.Errorf("unexpected downstream reply %v", resp)
					}
					done <- err
				}()
				select {
				case incoming := <-relay.incoming:
					if !proto.Equal(incoming, request) {
						t.Fatal("relay changed request")
					}
					resp, err := host.ImportWorkflowExecution(attempt, incoming)
					check(err)
					if resp.EventsApplied != applied || (len(resp.Token) > 0) != applied {
						t.Fatalf("unexpected upstream response %v", resp)
					}
				case err := <-done:
					t.Fatalf("premature client exit %v", err)
				}
				verify(rows)
				t.Logf("upstream OK, SQL %s visible before relay shutdown", rows)
				server.Stop()
				if err := <-done; status.Code(err) != codes.Unavailable || !bytes.Equal(old, request.Token) {
					t.Fatalf("expected lost reply and unchanged token: %v", err)
				}
				t.Log("downstream Unavailable with original token")
			}
			snapshot := func() string {
				cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId, "-v", "wid="+target.WorkflowId)
				cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
				cmd.Stdin = strings.NewReader(`SELECT db_record_version,next_event_id,e.last_write_version,md5(e.data),md5(e.state) FROM executions e JOIN current_executions c ON e.run_id=c.run_id WHERE c.workflow_id=:'wid' AND c.last_write_version=1 AND e.run_id=uuid_send(:'rid'::uuid);
SELECT string_agg(node_id::text,',' ORDER BY node_id),md5(string_agg(h::text,',' ORDER BY node_id,txn_id)) FROM history_node h WHERE tree_id=uuid_send(:'rid'::uuid);`)
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("snapshot %v %s", err, out)
				}
				t.Logf("stored %s", out)
				return string(out)
			}
			if concurrent || handlerCrash {
				stage(2, 4, true, 6, "0|4")
				request.HistoryBatches = nil
				original := bytes.Clone(request.Token)
				sql := func(query string) string {
					t.Helper()
					cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId, "-v", "wid="+target.WorkflowId)
					cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
					cmd.Stdin = strings.NewReader(query)
					out, err := cmd.CombinedOutput()
					if err != nil {
						t.Fatalf("fault SQL %v %s", err, out)
					}
					return strings.TrimSpace(string(out))
				}
				const state = `SELECT (SELECT count(*) FROM current_executions WHERE workflow_id=:'wid'),md5(string_agg(h::text,',' ORDER BY node_id,txn_id)) FROM history_node h WHERE tree_id=uuid_send(:'rid'::uuid);`
				staged := sql(state)
				if !strings.HasPrefix(staged, "0|") {
					t.Fatal(staged)
				}
				if concurrent {
					// Hold each insert open long enough to observe both outbound
					// payloads before the transaction becomes visible.
					sql(`CREATE FUNCTION import_overlap() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(827361, 492153);
  PERFORM pg_sleep(2);
  RETURN NEW;
END $$;
CREATE TRIGGER import_overlap AFTER INSERT ON executions FOR EACH ROW
WHEN (NEW.run_id = uuid_send(:'rid'::uuid)) EXECUTE FUNCTION import_overlap();`)
					defer sql(`DROP TRIGGER import_overlap ON executions; DROP FUNCTION import_overlap();`)
					type result struct {
						caller  int
						resp    *historyservice.ImportWorkflowExecutionResponse
						err     error
						elapsed time.Duration
					}
					budget := 10 * time.Second
					if automatic {
						budget = 90 * time.Second
					}
					started := time.Now()
					attempt, cancel := context.WithTimeout(ctx, budget)
					defer cancel()
					start := make(chan struct{})
					redirected := make(chan struct{})
					results := make(chan result, 2)
					var sent [2]chan struct{}
					var routes [2]*importRoute
					var callers [2]historyservice.HistoryServiceClient
					for i := range sent {
						sent[i] = make(chan struct{}, 1)
						var client historyservice.HistoryServiceClient
						if automatic {
							routes[i] = &importRoute{sent: sent[i], original: request}
							client = routes[i].client(t, defaults)
							callers[i] = client
							if i == 0 {
								host = client
							}
						} else {
							client = connect(first, grpc.WithStatsHandler(importSent{sent[i]}))
						}
						input := proto.Clone(request).(*historyservice.ImportWorkflowExecutionRequest)
						go func() {
							<-start
							if multi && !automatic && i == 1 {
								select {
								case <-redirected:
								case <-attempt.Done():
									return
								}
							}
							resp, err := client.ImportWorkflowExecution(attempt, input)
							if automatic && err != nil {
								err = serviceerror.ToStatus(err).Err()
							}
							results <- result{i, resp, err, time.Since(started)}
						}()
					}
					close(start)
					const overlap = `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=827361 AND objid=492153 AND objsubid=2 AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database());`
					for sql(overlap) != "1" {
						if attempt.Err() != nil {
							t.Fatal("no concurrent insert marker")
						}
						time.Sleep(25 * time.Millisecond)
					}
					if multi && !automatic {
						var remote peer.Peer
						resp, err := survivor.ImportWorkflowExecution(attempt, request, grpc.Peer(&remote))
						st := status.Convert(err)
						if resp != nil || remote.Addr == nil || remote.Addr.String() != "127.0.0.1:7334" || st.Code() != codes.Aborted || len(st.Details()) != 1 {
							t.Fatalf("non-owner route %v peer=%v", err, remote.Addr)
						}
						route, ok := st.Details()[0].(*details.ShardOwnershipLostFailure)
						if !ok || route.OwnerHost != "127.0.0.1:7234" || route.CurrentHost != "127.0.0.1:7334" || st.Message() != "Shard is owned by:127.0.0.1:7234 but not by 127.0.0.1:7334" || sql(overlap) != "1" {
							t.Fatalf("wrong routing failure %v %v", err, st.Details())
						}
						t.Logf("in-flight non-owner route %v", route)
						close(redirected)
					}
					for _, signal := range sent {
						select {
						case <-signal:
						case <-attempt.Done():
							t.Fatal(attempt.Err())
						}
					}
					verify("0|4")
					if sql(state) != staged || sql(overlap) != "1" || len(results) != 0 {
						t.Fatal("both calls must be outstanding during uncommitted insert")
					}
					t.Log("both final payloads sent, insert open, zero replies, SQL 0|4")
					moveShard := func() {
						epoch := func() int64 {
							v, err := strconv.ParseInt(sql(fmt.Sprintf("SELECT range_id FROM shards WHERE shard_id=%d;", shardID)), 10, 64)
							check(err)
							return v
						}
						old := epoch()
						transfer()
						deadline := time.Now().Add(30 * time.Second)
						for epoch() <= old {
							if time.Now().After(deadline) {
								t.Fatal("shard range did not advance")
							}
							time.Sleep(100 * time.Millisecond)
						}
						t.Logf("shard %d range %d -> %d", shardID, old, epoch())
					}
					if automatic {
						moveShard()
					} else if inFlight {
						moveShard()
						for range 2 {
							r := <-results
							if r.resp != nil || status.Code(r.err) != codes.Unavailable {
								t.Fatalf("caller %d interrupted result %v %v", r.caller, r.resp, r.err)
							}
							t.Logf("caller %d interrupted %v", r.caller, r.err)
						}
						verify("0|4")
						if sql(overlap) != "0" || sql(state) != staged || !bytes.Equal(original, request.Token) {
							t.Fatal("unexpected state after owner crash")
						}
						retry, stop := context.WithTimeout(ctx, 10*time.Second)
						defer stop()
						release := make(chan struct{})
						for i := range sent {
							sent[i] = make(chan struct{}, 1)
							conn, err := grpc.NewClient("passthrough:///127.0.0.1:7334", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithStatsHandler(importSent{sent[i]}))
							check(err)
							defer conn.Close()
							client := historyservice.NewHistoryServiceClient(conn)
							input := proto.Clone(request).(*historyservice.ImportWorkflowExecutionRequest)
							go func() {
								<-release
								var remote peer.Peer
								resp, err := client.ImportWorkflowExecution(retry, input, grpc.Peer(&remote))
								if remote.Addr == nil || remote.Addr.String() != "127.0.0.1:7334" {
									err = fmt.Errorf("wrong survivor peer %v: %v", remote.Addr, err)
								}
								results <- result{i, resp, err, time.Since(started)}
							}()
						}
						close(release)
						for _, signal := range sent {
							select {
							case <-signal:
							case <-retry.Done():
								t.Fatal(retry.Err())
							}
						}
						for sql(overlap) != "1" {
							if retry.Err() != nil || len(results) != 0 {
								t.Fatalf("survivor insert missing: %+v", <-results)
							}
							time.Sleep(25 * time.Millisecond)
						}
						verify("0|4")
						if sql(state) != staged || sql(overlap) != "1" || len(results) != 0 {
							t.Fatal("survivor retries did not overlap")
						}
						t.Log("both retries outstanding on survivor with uncommitted insert")
					}
					if defaults {
						want := []string{"127.0.0.1:7334/Aborted", "127.0.0.1:7234/Unavailable", "127.0.0.1:7334/Aborted", "127.0.0.1:7234/Unavailable"}
						for range 2 {
							r := <-results
							trace := routes[r.caller].trace
							t.Logf("default caller=%d elapsed=%s outcome=%v wire=%v", r.caller, r.elapsed, r.err, trace)
							if r.resp != nil || status.Code(r.err) != codes.Unavailable || !slices.Equal(trace, want) || attempt.Err() != nil {
								t.Fatal("expected production policy exhaustion before application retry")
							}
						}
						verify("0|4")
						if sql(overlap) != "0" || sql(state) != staged || !bytes.Equal(request.Token, original) {
							t.Fatal("unexpected durable state after default policy exhaustion")
						}
						t.Logf("default exhausted, transfer complete, SQL 0|4 staged=%s", staged)
						// One new application call per original client, using the exact
						// same token, resolver, policy and remaining caller deadline.
						resume := make(chan struct{})
						for i, client := range callers {
							input := proto.Clone(request).(*historyservice.ImportWorkflowExecutionRequest)
							go func() {
								<-resume
								resp, err := client.ImportWorkflowExecution(attempt, input)
								if err != nil {
									err = serviceerror.ToStatus(err).Err()
								}
								results <- result{i, resp, err, time.Since(started)}
							}()
						}
						close(resume)
					}
					wins := 0
					for range 2 {
						r := <-results
						if automatic {
							routes[r.caller].verify(t, r.caller, status.Code(r.err))
							if defaults && len(routes[r.caller].trace) != 5 {
								t.Fatal("expected exactly one survivor call per explicit retry")
							}
						}
						t.Logf("caller %d: %v", r.caller, r.err)
						if r.err == nil && r.resp != nil && !r.resp.EventsApplied && len(r.resp.Token) == 0 {
							wins++
						} else if r.resp != nil || status.Code(r.err) != codes.AlreadyExists || status.Convert(r.err).Message() != "duplicate task, completing it" {
							t.Fatalf("unexpected concurrent result %v %v", r.resp, r.err)
						}
					}
					if wins != 1 || sql(state) != "1|"+strings.TrimPrefix(staged, "0|") {
						t.Fatalf("wins=%d or changed physical history", wins)
					}
					verify("1|4")
					before := snapshot()
					if automatic {
						if attempt.Err() != nil || !bytes.Equal(request.Token, original) {
							t.Fatal("automatic recovery exceeded budget or changed token")
						}
						if defaults {
							t.Logf("default exhaustion then explicit retry single commit in %s", time.Since(started))
						} else {
							t.Logf("automatic recovery single commit in %s", time.Since(started))
						}
					}
					for index, side := range []string{first, second} {
						if inFlight {
							side = second
						}
						var err error
						if automatic {
							_, err = adminservice.NewAdminServiceClient(frontend).ImportWorkflowExecution(attempt, &adminservice.ImportWorkflowExecutionRequest{Namespace: name, Execution: target, VersionHistory: request.VersionHistory, Token: original})
						} else {
							_, err = host.ImportWorkflowExecution(ctx, request)
						}
						if status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != "duplicate task, completing it" || snapshot() != before {
							t.Fatalf("%s replay %v", side, err)
						}
						if index == 0 && multi {
							if inFlight {
								break
							}
							moveShard()
							if snapshot() != before {
								t.Fatal("transfer changed durable state")
							}
							continue
						}
						if index == 0 {
							crash(second)
						}
					}
					got := read(target)
					if !strings.HasPrefix(before, "2|6|1|") || !strings.Contains(before, "\n1,3,4,5|") || snapshot() != before || len(got.HistoryBatches) != 4 || fmt.Sprint(got.HistoryNodeIds) != "[1 3 4 5]" {
						t.Fatalf("unexpected state %s nodes %v", before, got.HistoryNodeIds)
					}
					for i, batch := range got.HistoryBatches {
						if !proto.Equal(batch, raw.HistoryBatches[i]) {
							t.Fatalf("cold batch %d changed", i)
						}
					}
					verify("1|4")
					t.Logf("concurrent commits %s -> %s exact cold nodes %v", first, second, got.HistoryNodeIds)
					return
				}
				manual := mode == "IMPORT_MANUAL_ROLLBACK"
				pending := mode == "IMPORT_PENDING_ROLLBACK"
				overlap := manual || pending
				forced := mode == "IMPORT_HANDLER_CRASH"
				pause := `PERFORM pg_sleep(120); RAISE EXCEPTION 'import pause expired';`
				var bypass string
				if manual {
					sql(`CREATE SEQUENCE import_release;`)
					bypass = `IF (SELECT is_called FROM import_release) THEN RETURN NEW; END IF;`
					pause = `WHILE NOT (SELECT is_called FROM import_release) LOOP
    IF clock_timestamp() >= statement_timestamp() + interval '120 seconds' THEN RAISE EXCEPTION 'import pause expired'; END IF;
    PERFORM pg_sleep(0.05);
  END LOOP;
  RETURN NEW;`
				} else if pending {
					pause = `PERFORM pg_sleep(11); RETURN NEW;`
				} else if !forced {
					pause = `PERFORM pg_sleep(4); RETURN NEW;`
				}
				sql(`CREATE FUNCTION import_pause() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  ` + bypass + `
  PERFORM pg_advisory_xact_lock(827361, 492153);
  ` + pause + `
END $$;
CREATE TRIGGER import_pause AFTER INSERT ON executions FOR EACH ROW
WHEN (NEW.run_id = uuid_send(:'rid'::uuid)) EXECUTE FUNCTION import_pause();`)
				released := false
				cleanup := func() {
					if manual {
						if !released {
							sql(`SELECT nextval('import_release');`)
						}
						sql(`DROP TRIGGER import_pause ON executions; DROP FUNCTION import_pause(); DROP SEQUENCE import_release;`)
						return
					}
					sql(`DROP TRIGGER IF EXISTS import_pause ON executions; DROP FUNCTION IF EXISTS import_pause();`)
				}
				defer cleanup()
				const marker = `FROM pg_locks WHERE locktype='advisory' AND classid=827361 AND objid=492153 AND objsubid=2 AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())`
				done := make(chan error, 1)
				go func() {
					_, err := host.ImportWorkflowExecution(ctx, request)
					done <- err
				}()
				deadline := time.Now().Add(10 * time.Second)
				for sql("SELECT count(*) "+marker) != "1" {
					select {
					case err := <-done:
						t.Fatalf("commit exited before trigger: %v", err)
					default:
					}
					if time.Now().After(deadline) {
						t.Fatal("no execution insert marker")
					}
					time.Sleep(50 * time.Millisecond)
				}
				verify("0|4")
				if sql(state) != staged || sql("SELECT count(*) "+marker) != "1" {
					t.Fatal("staged state or open transaction changed")
				}
				pid := servers.PIDs()["history"]
				t.Logf("%s pid=%d AFTER INSERT blocked, SQL 0|4 staged=%s", first, pid, staged)
				var backend string
				if !forced {
					lookup := "SELECT pid " + marker
					if !manual {
						lookup += " AND pid IN (SELECT pid FROM pg_stat_activity WHERE wait_event='PgSleep')"
					}
					backend = sql(lookup)
					if backend == "" {
						t.Fatal("missing sleeping import backend")
					}
				}
				killed := time.Now()
				check(servers.CrashService("history"))
				if err := <-done; status.Code(err) != codes.Unavailable || !bytes.Equal(original, request.Token) {
					t.Fatalf("interrupted commit: %v", err)
				}
				restarting := time.Now()
				var started chan error
				if !forced {
					interruptedAt := time.Since(killed)
					if overlap {
						startCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
						started = make(chan error, 1)
						go func() {
							defer close(started)
							started <- servers.StartStoppedHistory(startCtx, second)
						}()
						defer func() {
							cancel()
							<-started
						}()
						waiter := `SELECT pid,wait_event,left(query,160) FROM pg_stat_activity
WHERE datname=current_database() AND wait_event_type='Lock' AND wait_event='transactionid'
AND query ILIKE '%FROM shards%FOR UPDATE%' AND ` + backend + ` = ANY(pg_blocking_pids(pid)) ORDER BY pid`
						for {
							select {
							case err := <-started:
								t.Fatalf("startup returned before shard wait: %v", err)
							default:
							}
							if blocked := sql(waiter); blocked != "" {
								verify("0|4")
								if sql(state) != staged || sql("SELECT pid "+marker) != backend || sql(waiter) != blocked {
									t.Fatal("changed staging or lost replacement lock dependency")
								}
								t.Logf("pending takeover %s -> %s at=%v backend=%s waiter=%s", first, second, time.Since(killed), backend, blocked)
								if manual {
									if sql("SELECT nextval('import_release')") != "1" {
										t.Fatal("manual gate was already released")
									}
									released = true
									t.Log("manual release after verified shard contention")
								}
								break
							}
							if sql("SELECT pid "+marker) != backend || time.Since(killed) > 15*time.Second {
								t.Fatal("no blocked replacement before rollback")
							}
							time.Sleep(75 * time.Millisecond)
						}
					}
					observe := "SELECT (SELECT count(*) " + marker + "),(SELECT count(*) FROM pg_stat_activity WHERE pid=" + backend + ")"
					var lastHeld time.Duration
					for {
						probe := time.Since(killed)
						observed := sql(observe)
						if observed == "0|0" {
							break
						}
						if observed == "1|1" {
							lastHeld = probe
						}
						if time.Since(killed) > 15*time.Second {
							t.Fatalf("backend %s still present or locked: %s", backend, observed)
						}
						time.Sleep(75 * time.Millisecond)
					}
					gone := time.Since(killed)
					verify("0|4")
					if sql(state) != staged {
						t.Fatal("rollback changed staged history or current owner")
					}
					t.Logf("%s rollback %s -> %s backend=%s unavailable=%v last-held=%v gone=%v SQL 0|4", mode, first, second, backend, interruptedAt, lastHeld, gone)
				} else {
					terminated := sql("SELECT pg_terminate_backend(pid,5000) " + marker)
					if (terminated != "" && terminated != "t") || sql("SELECT count(*) "+marker) != "0" || sql(state) != staged {
						t.Fatalf("transaction did not roll back: %q", terminated)
					}
				}
				if !manual {
					cleanup()
				}
				verify("0|4")
				if overlap {
					check(<-started)
					verify("0|4")
					if sql(state) != staged {
						t.Fatal("replacement changed staged state before retry")
					}
				} else {
					restarting = time.Now()
					check(servers.StartStoppedHistory(ctx, second))
				}
				if servers.PIDs()["history"] == pid || !bytes.Equal(original, request.Token) {
					t.Fatal("unchanged History PID or changed token")
				}
				host = connect(second)
				commit, err := host.ImportWorkflowExecution(ctx, request)
				check(err)
				if commit.EventsApplied || len(commit.Token) != 0 || sql(state) != "1|"+strings.TrimPrefix(staged, "0|") {
					t.Fatalf("unexpected resumed commit %v", commit)
				}
				verify("1|4")
				t.Logf("%s recovery %s -> %s restart-to-verified=%v kill-to-verified=%v", mode, first, second, time.Since(restarting), time.Since(killed))
				before := snapshot()
				crash(first)
				_, err = host.ImportWorkflowExecution(ctx, request)
				if status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != "duplicate task, completing it" {
					t.Fatalf("cold replay %v", err)
				}
				got := read(target)
				if !strings.HasPrefix(before, "2|6|1|") || !strings.Contains(before, "\n1,3,4,5|") || snapshot() != before || len(got.HistoryBatches) != 4 || fmt.Sprint(got.HistoryNodeIds) != "[1 3 4 5]" {
					t.Fatalf("unexpected recovered state %s nodes %v", before, got.HistoryNodeIds)
				}
				for i, batch := range got.HistoryBatches {
					if !proto.Equal(batch, raw.HistoryBatches[i]) {
						t.Fatalf("cold batch %d changed", i)
					}
				}
				t.Logf("handler crash %s -> %s exact cold nodes %v", first, second, got.HistoryNodeIds)
				return
			}
			rows, physical := "1|6", "1,3,4,4,5,5"
			if lostCommit {
				rows, physical = "1|4", "1,3,4,5"
			} else {
				request.HistoryBatches = raw.HistoryBatches[2:]
				drop("0|4", true)
			}
			crash(second)
			if lostCommit {
				stage(2, 4, true, 6, "0|4")
			} else {
				stage(2, 4, true, 6, "0|6")
			}
			request.HistoryBatches = nil
			original := proto.Clone(request)
			drop(rows, false)
			if lostCommit {
				// Bind the snapshot to one execution and one current pointer, including
				// the current row bytes, before any replacement can see the token.
				base := snapshot
				snapshot = func() string {
					t.Helper()
					cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "wid="+target.WorkflowId, "-v", "rid="+target.RunId)
					cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
					cmd.Stdin = strings.NewReader(`SELECT (SELECT count(*) FROM executions WHERE workflow_id=:'wid'),count(*),count(*) FILTER (WHERE run_id=uuid_send(:'rid'::uuid)),md5(string_agg(c::text,',')) FROM current_executions c WHERE workflow_id=:'wid';`)
					out, err := cmd.CombinedOutput()
					check(err)
					if !bytes.HasPrefix(out, []byte("1|1|1|")) {
						t.Fatalf("execution or current row mismatch: %s", out)
					}
					return base() + string(out)
				}
			}
			before := snapshot()
			replay := func() {
				t.Helper()
				if !proto.Equal(original, request) || snapshot() != before {
					t.Fatal("commit request or persisted state changed before replay")
				}
				resp, err := host.ImportWorkflowExecution(ctx, request)
				if resp != nil || status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != "duplicate task, completing it" || snapshot() != before {
					t.Fatalf("commit replay %v: %v", resp, err)
				}
				verify(rows)
			}
			crash(first)
			if lostCommit {
				if snapshot() != before || !proto.Equal(original, request) {
					t.Fatal("cold restart changed commit or durable rows")
				}
				gate := &commitReplayGate{sent: make(chan string, 2), release: make(chan struct{})}
				direct := connect(first, grpc.WithStatsHandler(gate))
				admin, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithStatsHandler(gate))
				check(err)
				defer admin.Close()
				attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
				defer cancel()
				results := make(chan error, 2)
				go func() {
					resp, err := direct.ImportWorkflowExecution(attempt, proto.Clone(request).(*historyservice.ImportWorkflowExecutionRequest))
					if resp != nil {
						err = fmt.Errorf("unexpected History response %v", resp)
					}
					results <- err
				}()
				go func() {
					req := &adminservice.ImportWorkflowExecutionRequest{Namespace: name, Execution: target, VersionHistory: request.VersionHistory, Token: bytes.Clone(request.Token)}
					resp, err := adminservice.NewAdminServiceClient(admin).ImportWorkflowExecution(attempt, req)
					if resp != nil {
						err = fmt.Errorf("unexpected Frontend response %v", resp)
					}
					results <- err
				}()
				seen := map[string]bool{}
				for range 2 {
					select {
					case path := <-gate.sent:
						seen[path] = true
					case err := <-results:
						t.Fatalf("early replay response %v", err)
					case <-attempt.Done():
						t.Fatalf("missing outbound replays %v", seen)
					}
				}
				if !seen["history"] || !seen["frontend"] || len(results) != 0 || snapshot() != before {
					t.Fatalf("cold replay overlap or snapshot mismatch %v", seen)
				}
				close(gate.release)
				for range 2 {
					err := <-results
					if status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != "duplicate task, completing it" {
						t.Fatalf("concurrent commit replay: %v", err)
					}
				}
				if len(gate.sent) != 0 || snapshot() != before || !proto.Equal(original, request) {
					t.Fatal("extra replay or changed durable state")
				}
				verify("1|4")
				got := read(target)
				if fmt.Sprint(got.HistoryNodeIds) != "[1 3 4 5]" || len(got.HistoryBatches) != 4 {
					t.Fatalf("unexpected concurrent history %v", got.HistoryNodeIds)
				}
				for i, batch := range got.HistoryBatches {
					if !proto.Equal(batch, raw.HistoryBatches[i]) {
						t.Fatalf("concurrent replay changed batch %d", i)
					}
				}
				t.Logf("cold concurrent commit replay %s -> %s History=AlreadyExists Frontend=AlreadyExists execution=1 current=1 nodes=[1 3 4 5]", first, second)
			}
			replay()
			if lostCommit {
				replay()
			}
			crash(second)
			if lostCommit {
				replay()
			}
			got := read(target)
			if !strings.HasPrefix(before, "2|6|1|") || !strings.Contains(before, "\n"+physical+"|") || snapshot() != before || len(got.HistoryBatches) != 4 || fmt.Sprint(got.HistoryNodeIds) != "[1 3 4 5]" {
				t.Fatalf("unexpected durable state %s logical nodes %v", before, got.HistoryNodeIds)
			}
			for i, batch := range got.HistoryBatches {
				if !proto.Equal(batch, raw.HistoryBatches[i]) {
					t.Fatalf("cold batch %d changed", i)
				}
			}
			verify(rows)
			if lostCommit {
				t.Logf("lost commit only %s -> %s run=%s three unchanged replays exact cold nodes %v", first, second, target.RunId, got.HistoryNodeIds)
				return
			}
			t.Logf("lost responses %s -> %s exact cold nodes %v", first, second, got.HistoryNodeIds)
			return
		}
		crash(second)
		resumePID := servers.PIDs()["history"]
		stagedDigest := func() string {
			t.Helper()
			verify("0|2")
			cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId, "-v", "wid="+target.WorkflowId)
			cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
			cmd.Stdin = strings.NewReader(`SELECT (SELECT count(*) FROM current_executions WHERE workflow_id=:'wid'),string_agg(node_id::text,',' ORDER BY node_id),md5(string_agg(h::text,',' ORDER BY node_id,txn_id)) FROM history_node h WHERE tree_id=uuid_send(:'rid'::uuid);`)
			out, err := cmd.CombinedOutput()
			check(err)
			if !strings.HasPrefix(string(out), "0|1,3|") {
				t.Fatalf("unexpected staged rows %s", out)
			}
			return string(out)
		}
		before := stagedDigest()
		stage(1, 2, false, 4, "0|2")
		reject := func(code codes.Code, message string, batches ...*commonpb.DataBlob) {
			t.Helper()
			request.HistoryBatches = batches
			_, err := host.ImportWorkflowExecution(ctx, request)
			st := status.Convert(err)
			if st.Code() != code || st.Message() != message || len(st.Details()) != 0 {
				t.Fatalf("expected %v %q, got %v", code, message, err)
			}
			if stagedDigest() != before {
				t.Fatal("rejection changed staged history")
			}
		}
		three, four, five := raw.HistoryBatches[1], raw.HistoryBatches[2], raw.HistoryBatches[3]
		reject(codes.Internal, "cannot add version history with a lower event id 3. Last event id: 3", three, four, five)
		const discontinuity = "event slices are not consecutive"
		reject(codes.InvalidArgument, discontinuity, four, four)
		reject(codes.InvalidArgument, discontinuity, five, four)
		reject(codes.InvalidArgument, discontinuity, three, five)
		reject(codes.InvalidArgument, discontinuity, four, five, four)
		// The same repeated ID inside a single blob has a different error.
		invalid := &historypb.History{}
		check(proto.Unmarshal(four.Data, invalid))
		invalid.Events = append(invalid.Events, invalid.Events[0])
		data, err := proto.Marshal(invalid)
		check(err)
		reject(codes.InvalidArgument, "event ID mismatch", &commonpb.DataBlob{EncodingType: four.EncodingType, Data: data})
		request.HistoryBatches = raw.HistoryBatches[3:]
		_, err = host.ImportWorkflowExecution(ctx, request)
		st := status.Convert(err)
		if st.Code() != codes.Aborted || st.Message() != "Resend events due to out of order delivery" || len(st.Details()) != 1 {
			t.Fatalf("unexpected gap: %v", err)
		}
		gap, ok := st.Details()[0].(*details.RetryReplicationFailure)
		if !ok || gap.NamespaceId != ns || gap.WorkflowId != target.WorkflowId || gap.RunId != target.RunId || gap.StartEventId != 3 || gap.EndEventId != 5 || gap.StartEventVersion != 1 || gap.EndEventVersion != 1 {
			t.Fatalf("wrong retry range %v", st.Details())
		}
		if stagedDigest() != before {
			t.Fatal("gap changed staged history")
		}
		if successorCommit {
			stage(2, 4, true, 6, "0|4")
			request.HistoryBatches = nil
			commit, err := host.ImportWorkflowExecution(ctx, request)
			check(err)
			if commit.EventsApplied || len(commit.Token) != 0 {
				t.Fatalf("invalid commit %v", commit)
			}
			verify("1|4")
			if servers.PIDs()["history"] != resumePID {
				t.Fatal("History changed between resume and commit")
			}
			_, err = verifiedExecutable(resumePID, second)
			check(err)
			crash(first)
			got := read(target)
			if len(got.HistoryBatches) != 4 || fmt.Sprint(got.HistoryNodeIds) != "[1 3 4 5]" {
				t.Fatalf("cold nodes %v", got.HistoryNodeIds)
			}
			for i, batch := range got.HistoryBatches {
				if !proto.Equal(batch, raw.HistoryBatches[i]) {
					t.Fatalf("cold batch %d changed", i)
				}
			}
			verify("1|4")
			t.Logf("successor commit %s -> %s -> %s pid=%d cold=%d run=%s exact cold nodes %v", first, second, first, resumePID, servers.PIDs()["history"], target.RunId, got.HistoryNodeIds)
			return
		}
		t.Logf("overlap and rejected batches preserved %s", before)
		if os.Getenv("MIXED_IMPORT") == "true" {
			request.VersionHistory = &historyspb.VersionHistory{Items: []*historyspb.VersionHistoryItem{{EventId: 3, Version: 1}, {EventId: 5, Version: 11}}}
			blob := func(events ...*historypb.HistoryEvent) *commonpb.DataBlob {
				data, err := proto.Marshal(&historypb.History{Events: events})
				check(err)
				return &commonpb.DataBlob{EncodingType: four.EncodingType, Data: data}
			}
			var suffix []*historypb.HistoryEvent
			for i := 2; i < 4; i++ {
				batch := &historypb.History{}
				check(proto.Unmarshal(raw.HistoryBatches[i].Data, batch))
				if len(batch.Events) != 1 || batch.Events[0].Version != 1 {
					t.Fatalf("unexpected suffix %v", batch)
				}
				batch.Events[0].Version = 11
				suffix = append(suffix, batch.Events[0])
				raw.HistoryBatches[i] = blob(batch.Events[0])
			}
			const mismatch = "event version mismatch"
			reject(codes.InvalidArgument, mismatch, three, raw.HistoryBatches[2])
			reject(codes.InvalidArgument, mismatch, three, raw.HistoryBatches[3])
			reject(codes.InvalidArgument, mismatch, four, raw.HistoryBatches[3])
			old := &historypb.History{}
			check(proto.Unmarshal(four.Data, old))
			reject(codes.InvalidArgument, mismatch, blob(old.Events[0], suffix[1]))
			reject(codes.InvalidArgument, "event ID mismatch", blob(old.Events[0], suffix[0]))
			t.Logf("mixed rejections preserved %s", before)
			divergent := os.Getenv("DIVERGENT_IMPORT") == "true"
			nodes := "4"
			if divergent {
				request.VersionHistory = raw.VersionHistory
				replacement := raw.HistoryBatches[2]
				raw.HistoryBatches[2] = four
				stage(2, 3, true, 5, "0|3")
				raw.HistoryBatches[2] = replacement
				request.VersionHistory = &historyspb.VersionHistory{Items: []*historyspb.VersionHistoryItem{{EventId: 3, Version: 1}, {EventId: 5, Version: 11}}}
				crash(first)
				first, second = second, first
				nodes = "5"
			}
			histories := stage(2, 4, true, 6, "0|"+nodes)
			if divergent {
				t.Logf("divergent staged %v", histories)
				if histories.CurrentVersionHistoryIndex != 1 || len(histories.Histories) != 2 || len(histories.Histories[0].Items) != 1 || !proto.Equal(histories.Histories[0].Items[0], &historyspb.VersionHistoryItem{EventId: 4, Version: 1}) {
					t.Fatal("wrong fork selection")
				}
			}
			crash(first)
			replayed := stage(2, 4, false, 6, "0|"+nodes)
			if divergent && !proto.Equal(histories, replayed) {
				t.Fatalf("fork changed on replay %v", replayed)
			}
			nested := os.Getenv("NESTED_IMPORT") == "true"
			sibling := os.Getenv("SIBLING_IMPORT") == "true"
			previousSignal := raw.HistoryBatches[2]
			previousClose := raw.HistoryBatches[3]
			if nested || sibling {
				lo := 3
				request.VersionHistory = &historyspb.VersionHistory{Items: []*historyspb.VersionHistoryItem{{EventId: 3, Version: 1}, {EventId: 4, Version: 11}, {EventId: 5, Version: 21}}}
				nodes = "6"
				if sibling {
					lo, nodes = 2, "7"
					request.VersionHistory = &historyspb.VersionHistory{Items: []*historyspb.VersionHistoryItem{{EventId: 3, Version: 1}, {EventId: 5, Version: 21}}}
				}
				for index := lo; index < 4; index++ {
					batch := &historypb.History{}
					check(proto.Unmarshal(raw.HistoryBatches[index].Data, batch))
					batch.Events[0].Version = 21
					data, err := proto.Marshal(batch)
					check(err)
					raw.HistoryBatches[index] = &commonpb.DataBlob{EncodingType: previousClose.EncodingType, Data: data}
				}
				histories = stage(lo, 4, true, 6, "0|"+nodes)
				if histories.CurrentVersionHistoryIndex != 2 || len(histories.Histories) != 3 || !proto.Equal(histories.Histories[0], replayed.Histories[0]) || !proto.Equal(histories.Histories[1], replayed.Histories[1]) {
					t.Fatalf("unexpected second fork %v", histories)
				}
				if sibling {
					ids := make(map[string]bool)
					var rootID string
					for index, history := range histories.Histories {
						branch := &persistencepb.HistoryBranch{}
						check(proto.Unmarshal(history.BranchToken, branch))
						if branch.TreeId != target.RunId || branch.BranchId == "" || ids[branch.BranchId] {
							t.Fatalf("invalid sibling branch %v", branch)
						}
						if index == 0 {
							rootID = branch.BranchId
							if len(branch.Ancestors) != 0 {
								t.Fatalf("unexpected root ancestry %v", branch)
							}
						} else if len(branch.Ancestors) != 1 || branch.Ancestors[0].BranchId != rootID || branch.Ancestors[0].BeginNodeId != 1 || branch.Ancestors[0].EndNodeId != 4 {
							t.Fatalf("wrong sibling range %v", branch)
						}
						ids[branch.BranchId] = true
					}
				}
				t.Logf("second fork staged %v", histories)
				crash(second)
				first, second = second, first
				if replay := stage(lo, 4, false, 6, "0|"+nodes); !proto.Equal(histories, replay) {
					t.Fatalf("second fork changed on replay %v", replay)
				}
			}
			third := os.Getenv("THIRD_FORK_IMPORT") == "true"
			staleThird := os.Getenv("STALE_THIRD_IMPORT") == "true"
			var verifyForks func()
			var supersededToken []byte
			if staleThird && !third {
				t.Fatal("stale continuation requires the third fork")
			}
			siblingLease := os.Getenv("SIBLING_LEASE_IMPORT") == "true"
			if siblingLease && (!sibling || !divergent || third) {
				t.Fatal("sibling lease requires the seven-node sibling case without a third fork")
			}
			siblingBatches := append([]*commonpb.DataBlob(nil), raw.HistoryBatches...)
			if third {
				if !sibling || !divergent {
					t.Fatal("third fork requires staged siblings")
				}
				prior := histories
				request.VersionHistory = &historyspb.VersionHistory{Items: []*historyspb.VersionHistoryItem{{EventId: 3, Version: 1}, {EventId: 4, Version: 11}, {EventId: 5, Version: 31}}}
				closeBatch := &historypb.History{}
				check(proto.Unmarshal(previousClose.Data, closeBatch))
				closeBatch.Events[0].Version = 31
				data, err := proto.Marshal(closeBatch)
				check(err)
				raw.HistoryBatches[2] = previousSignal
				raw.HistoryBatches[3] = &commonpb.DataBlob{EncodingType: previousClose.EncodingType, Data: data}
				nodes = "8"
				beforeThird := bytes.Clone(request.Token)
				histories = stage(3, 4, true, 6, "0|8")
				if histories.CurrentVersionHistoryIndex != 3 || len(histories.Histories) != 4 {
					t.Fatalf("wrong third fork selection %v", histories)
				}
				ids := make(map[string]bool)
				parent := &persistencepb.HistoryBranch{}
				check(proto.Unmarshal(prior.Histories[1].BranchToken, parent))
				for index, history := range histories.Histories {
					branch := &persistencepb.HistoryBranch{}
					check(proto.Unmarshal(history.BranchToken, branch))
					if branch.TreeId != target.RunId || branch.BranchId == "" || ids[branch.BranchId] {
						t.Fatalf("invalid third fork branch %v", branch)
					}
					ids[branch.BranchId] = true
					if index < 3 && !proto.Equal(history, prior.Histories[index]) {
						t.Fatalf("third fork changed branch %d", index)
					}
					if index == 3 {
						if len(branch.Ancestors) != 2 || !proto.Equal(branch.Ancestors[0], parent.Ancestors[0]) || branch.Ancestors[1].BranchId != parent.BranchId || branch.Ancestors[1].BeginNodeId != 4 || branch.Ancestors[1].EndNodeId != 5 {
							t.Fatalf("wrong third fork ancestry %v", branch)
						}
					}
				}
				crash(second)
				first, second = second, first
				if replay := stage(3, 4, false, 6, "0|8"); !proto.Equal(histories, replay) {
					t.Fatalf("third fork changed on replay %v", replay)
				}
				if staleThird {
					supersededToken = bytes.Clone(request.Token)
					original := &persistencepb.HistoryBranch{}
					check(proto.Unmarshal(histories.Histories[3].BranchToken, original))
					request.Token = beforeThird
					nodes = "9"
					resumed := stage(3, 4, true, 6, "0|9")
					if len(resumed.Histories) != 4 || resumed.CurrentVersionHistoryIndex != 3 {
						t.Fatalf("wrong stale continuation %v", resumed)
					}
					replacement := &persistencepb.HistoryBranch{}
					check(proto.Unmarshal(resumed.Histories[3].BranchToken, replacement))
					if replacement.BranchId == "" || ids[replacement.BranchId] || replacement.TreeId != target.RunId || len(replacement.Ancestors) != 2 || !proto.Equal(original.Ancestors[0], replacement.Ancestors[0]) || !proto.Equal(original.Ancestors[1], replacement.Ancestors[1]) {
						t.Fatalf("wrong resumed ancestry %v", replacement)
					}
					histories.Histories[3].BranchToken = resumed.Histories[3].BranchToken
					if !proto.Equal(histories, resumed) {
						t.Fatalf("stale continuation changed more than the fork token %v", resumed)
					}
					verifyForks = func() {
						t.Helper()
						cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId, "-v", "original="+original.BranchId, "-v", "replacement="+replacement.BranchId)
						cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
						cmd.Stdin = strings.NewReader(`SELECT count(*),count(DISTINCT n.branch_id),min(n.node_id),max(n.node_id)
FROM history_node n JOIN history_tree b USING (shard_id,tree_id,branch_id)
WHERE n.tree_id=uuid_send(:'rid'::uuid) AND n.branch_id IN (uuid_send(:'original'::uuid),uuid_send(:'replacement'::uuid));`)
						out, err := cmd.CombinedOutput()
						check(err)
						if strings.TrimSpace(string(out)) != "2|2|5|5" {
							t.Fatalf("wrong durable third forks %s", out)
						}
					}
					verifyForks()
					crash(second)
					first, second = second, first
					if replay := stage(3, 4, false, 6, "0|9"); !proto.Equal(resumed, replay) {
						t.Fatalf("resumed fork changed on replay %v", replay)
					}
				}
			}
			request.HistoryBatches = nil
			if siblingLease {
				attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
				defer cancel()
				sql := func(query string) string {
					t.Helper()
					cmd := exec.CommandContext(attempt, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId, "-v", "wid="+target.WorkflowId)
					cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
					cmd.Stdin = strings.NewReader(query)
					out, err := cmd.CombinedOutput()
					if err != nil {
						t.Fatalf("sibling SQL %v %s", err, out)
					}
					return strings.TrimSpace(string(out))
				}
				const state = `SELECT (SELECT count(*) FROM current_executions WHERE workflow_id=:'wid'),md5(string_agg(h::text,',' ORDER BY node_id,txn_id)) FROM history_node h WHERE tree_id=uuid_send(:'rid'::uuid);`
				const locked = `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=827361 AND objid=492153 AND objsubid=2 AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database());`
				staged := sql(state)
				if !strings.HasPrefix(staged, "0|") {
					t.Fatal(staged)
				}
				sql(`CREATE SEQUENCE sibling_release;
CREATE FUNCTION sibling_pause() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE expires timestamptz := clock_timestamp() + interval '25 seconds';
BEGIN
  PERFORM pg_advisory_xact_lock(827361, 492153);
  WHILE NOT (SELECT is_called FROM sibling_release) LOOP
    IF clock_timestamp() >= expires THEN RAISE EXCEPTION 'sibling pause expired'; END IF;
    PERFORM pg_sleep(0.05);
  END LOOP;
  RETURN NEW;
END $$;
CREATE TRIGGER sibling_pause AFTER INSERT ON executions FOR EACH ROW
WHEN (NEW.run_id = uuid_send(:'rid'::uuid)) EXECUTE FUNCTION sibling_pause();`)
				sent := make(chan struct{}, 1)
				conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithStatsHandler(importSent{sent}))
				check(err)
				defer conn.Close()
				type result struct {
					resp *historyservice.ImportWorkflowExecutionResponse
					err  error
				}
				start := func(client historyservice.HistoryServiceClient) <-chan result {
					done := make(chan result, 1)
					input := proto.Clone(request).(*historyservice.ImportWorkflowExecutionRequest)
					go func() {
						resp, err := client.ImportWorkflowExecution(attempt, input)
						done <- result{resp, err}
					}()
					return done
				}
				winner := start(host)
				for sql(locked) != "1" {
					select {
					case early := <-winner:
						t.Fatalf("missing sibling insert: %v", early.err)
					case <-time.After(25 * time.Millisecond):
					}
				}
				loser := start(historyservice.NewHistoryServiceClient(conn))
				select {
				case <-sent:
				case <-attempt.Done():
					t.Fatal(attempt.Err())
				}
				verify("0|7")
				if sql(state) != staged || sql(locked) != "1" || len(winner) != 0 || len(loser) != 0 {
					t.Fatal("missing sibling overlap before publication")
				}
				sql(`SELECT nextval('sibling_release');`)
				published, duplicate := <-winner, <-loser
				t.Logf("sibling publication winner=%v duplicate=%v", published.err, duplicate.err)
				check(published.err)
				if !proto.Equal(published.resp, &historyservice.ImportWorkflowExecutionResponse{}) || duplicate.resp != nil || status.Code(duplicate.err) != codes.AlreadyExists || status.Convert(duplicate.err).Message() != "duplicate task, completing it" {
					t.Fatalf("unexpected sibling responses %v %v", published.resp, duplicate.resp)
				}
				if sql(state) != "1|"+strings.TrimPrefix(staged, "0|") || sql(locked) != "0" {
					t.Fatal("changed sibling rows or outstanding insert")
				}
				sql(`DROP TRIGGER sibling_pause ON executions; DROP FUNCTION sibling_pause(); DROP SEQUENCE sibling_release;`)
				t.Log("sibling lease overlap OK+AlreadyExists unchanged seven nodes")
			} else {
				commit, err := host.ImportWorkflowExecution(ctx, request)
				check(err)
				if commit.EventsApplied || len(commit.Token) != 0 {
					t.Fatalf("invalid commit %v", commit)
				}
			}
			verify("1|" + nodes)
			crash(second)
			if staleThird {
				if len(supersededToken) == 0 || bytes.Equal(supersededToken, request.Token) {
					t.Fatal("missing distinct superseded token")
				}
				published := func() string {
					t.Helper()
					cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId, "-v", "wid="+target.WorkflowId)
					cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
					cmd.Stdin = strings.NewReader(`SELECT e.next_event_id,e.last_write_version,c.last_write_version,md5(e::text),md5(c::text)
FROM executions e JOIN current_executions c ON e.run_id=c.run_id
WHERE c.workflow_id=:'wid' AND e.run_id=uuid_send(:'rid'::uuid);
SELECT count(*),md5(string_agg(b::text,',' ORDER BY branch_id)) FROM history_tree b WHERE tree_id=uuid_send(:'rid'::uuid);
SELECT count(*),md5(string_agg(n::text,',' ORDER BY branch_id,node_id,txn_id)) FROM history_node n WHERE tree_id=uuid_send(:'rid'::uuid);`)
					out, err := cmd.CombinedOutput()
					check(err)
					rows := strings.Split(strings.TrimSpace(string(out)), "\n")
					if len(rows) != 3 || !strings.HasPrefix(rows[0], "6|31|31|") || !strings.HasPrefix(rows[1], "5|") || !strings.HasPrefix(rows[2], "9|") {
						t.Fatalf("unexpected published fork state %s", out)
					}
					return string(out)
				}
				beforeFinalize := published()
				request.Token = supersededToken
				response, err := host.ImportWorkflowExecution(ctx, request)
				if response != nil || status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != "duplicate task, completing it" {
					t.Fatalf("superseded finalization: response present=%t error=%v", response != nil, err)
				}
				if published() != beforeFinalize {
					t.Fatal("superseded finalization changed published rows")
				}
				crash(first)
			}
			got := read(target)
			if len(got.HistoryBatches) != 4 || fmt.Sprint(got.HistoryNodeIds) != "[1 3 4 5]" {
				t.Fatalf("cold nodes %v", got.HistoryNodeIds)
			}
			for i, batch := range got.HistoryBatches {
				if !proto.Equal(batch, raw.HistoryBatches[i]) {
					t.Fatalf("cold batch %d changed", i)
				}
			}
			verify("1|" + nodes)
			if divergent {
				old, err := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: target, StartEventId: 1, EndEventId: 4, EndEventVersion: 1, MaximumPageSize: 100}})
				check(err)
				if !proto.Equal(got.VersionHistory, histories.Histories[histories.CurrentVersionHistoryIndex]) || !proto.Equal(old.Response.VersionHistory, histories.Histories[0]) || len(old.Response.HistoryBatches) != 3 || !proto.Equal(old.Response.HistoryBatches[2], four) {
					t.Fatalf("wrong cold branches current=%v old=%v", got.VersionHistory, old.Response)
				}
				if nested || sibling {
					middle := readThrough(target, 5, 11)
					if !proto.Equal(middle.VersionHistory, histories.Histories[1]) || fmt.Sprint(middle.HistoryNodeIds) != "[1 3 4 5]" || len(middle.HistoryBatches) != 4 || !proto.Equal(middle.HistoryBatches[3], previousClose) || fmt.Sprint(old.Response.HistoryNodeIds) != "[1 3 4]" {
						t.Fatalf("wrong nested branches %v %v", middle, old.Response)
					}
					for i := 0; i < 2; i++ {
						if !proto.Equal(middle.HistoryBatches[i], raw.HistoryBatches[i]) || !proto.Equal(old.Response.HistoryBatches[i], raw.HistoryBatches[i]) {
							t.Fatalf("wrong ancestor batch %d", i)
						}
					}
					if !proto.Equal(middle.HistoryBatches[2], previousSignal) {
						t.Fatal("wrong v11 signal")
					}
					if third {
						other := readThrough(target, 5, 21)
						if !proto.Equal(other.VersionHistory, histories.Histories[2]) || fmt.Sprint(other.HistoryNodeIds) != "[1 3 4 5]" || len(other.HistoryBatches) != 4 {
							t.Fatalf("wrong v21 sibling %v", other)
						}
						for index, batch := range other.HistoryBatches {
							if !proto.Equal(batch, siblingBatches[index]) {
								t.Fatalf("wrong v21 batch %d", index)
							}
						}
					}
					if sibling {
						t.Logf("sibling cold middle=%v", middle.VersionHistory.Items)
					} else {
						t.Logf("nested cold middle=%v", middle.VersionHistory.Items)
					}
				}
				t.Logf("divergent cold current=%v old=%v", got.VersionHistory.Items, old.Response.VersionHistory.Items)
			}
			items := got.GetVersionHistory().GetItems()
			if len(items) != len(request.VersionHistory.Items) {
				t.Fatalf("unexpected cold versions %v", items)
			}
			for i, item := range items {
				if !proto.Equal(item, request.VersionHistory.Items[i]) {
					t.Fatalf("unexpected cold version %v", item)
				}
			}
			cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId, "-v", "wid="+target.WorkflowId)
			cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
			cmd.Stdin = strings.NewReader(`SELECT e.next_event_id,e.last_write_version,c.last_write_version FROM executions e JOIN current_executions c ON e.run_id=c.run_id WHERE c.workflow_id=:'wid' AND e.run_id=uuid_send(:'rid'::uuid);`)
			out, err := cmd.CombinedOutput()
			check(err)
			want := "6|11|11"
			if nested || sibling {
				want = "6|21|21"
			}
			if third {
				want = "6|31|31"
			}
			if strings.TrimSpace(string(out)) != want {
				t.Fatalf("unexpected mixed execution %s", out)
			}
			t.Logf("mixed cold versions %v rows %s", items, out)
			if verifyForks != nil {
				verifyForks()
				t.Log("stale third fork cold four logical five physical verified")
				t.Log("superseded finalize AlreadyExists unchanged replacement verified")
			} else if third {
				t.Log("third fork cold four branches verified with eight nodes")
			}
			t.Logf("interrupted import %s -> %s run=%s exact cold nodes %v", first, second, target.RunId, got.HistoryNodeIds)
			return
		}
		query := func(text string) string {
			t.Helper()
			cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId, "-v", "wid="+target.WorkflowId)
			cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
			cmd.Stdin = strings.NewReader(text)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("race SQL %v %s", err, out)
			}
			return strings.TrimSpace(string(out))
		}
		// Only the valid continuation should reach the first new node.
		query(`CREATE FUNCTION pause_continuation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_xact_lock(827361, 492154);
  PERFORM pg_sleep(2);
  RETURN NEW;
END $$;
CREATE TRIGGER pause_continuation BEFORE INSERT ON history_node FOR EACH ROW
WHEN (NEW.tree_id = uuid_send(:'rid'::uuid) AND NEW.node_id = 4) EXECUTE FUNCTION pause_continuation();`)
		defer query(`DROP TRIGGER pause_continuation ON history_node; DROP FUNCTION pause_continuation();`)
		const marker = `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=827361 AND objid=492154 AND objsubid=2 AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database());`
		attempt, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		type outcome struct {
			resp *historyservice.ImportWorkflowExecutionResponse
			err  error
		}
		submit := func(client historyservice.HistoryServiceClient, lo int) <-chan outcome {
			input := proto.Clone(request).(*historyservice.ImportWorkflowExecutionRequest)
			input.HistoryBatches = raw.HistoryBatches[lo:]
			done := make(chan outcome, 1)
			go func() {
				resp, err := client.ImportWorkflowExecution(attempt, input)
				done <- outcome{resp, err}
			}()
			return done
		}
		sent := make(chan struct{}, 1)
		peerConn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithStatsHandler(importSent{sent}))
		check(err)
		defer peerConn.Close()
		valid := submit(host, 2)
		for query(marker) != "1" {
			select {
			case result := <-valid:
				t.Fatalf("valid request exited before node 4 gate: %v", result.err)
			case <-attempt.Done():
				t.Fatal(attempt.Err())
			case <-time.After(25 * time.Millisecond):
			}
		}
		overlap := submit(historyservice.NewHistoryServiceClient(peerConn), 1)
		select {
		case <-sent:
		case <-attempt.Done():
			t.Fatal(attempt.Err())
		}
		if stagedDigest() != before || query(marker) != "1" || len(valid) != 0 {
			t.Fatal("overlap missed the uncommitted valid append")
		}
		t.Log("overlap [3 4 5] sent while valid node 4 blocked, prefix unchanged")
		checkOverlap := func(resp *historyservice.ImportWorkflowExecutionResponse, err error) {
			t.Helper()
			failure := status.Convert(err)
			if resp != nil || failure.Code() != codes.Internal || failure.Message() != "cannot add version history with a lower event id 3. Last event id: 3" || len(failure.Details()) != 0 {
				t.Fatalf("unexpected overlap response %v: %v", resp, err)
			}
		}
		rejected := <-overlap
		checkOverlap(rejected.resp, rejected.err)
		t.Logf("concurrent rejection %v", rejected.err)
		accepted := <-valid
		check(accepted.err)
		acceptStage(2, 4, true, 6, "0|4", accepted.resp)
		finish := func(label string) {
			t.Helper()
			const nodes = `SELECT string_agg(node_id::text,',' ORDER BY node_id),md5(string_agg(h::text,',' ORDER BY node_id,txn_id)) FROM history_node h WHERE tree_id=uuid_send(:'rid'::uuid);`
			physical := query(nodes)
			if !strings.HasPrefix(physical, "1,3,4,5|") || query(`SELECT count(*) FROM current_executions WHERE workflow_id=:'wid';`) != "0" {
				t.Fatalf("unexpected rows after race %s", physical)
			}
			crash(first)
			stage(2, 4, false, 6, "0|4")
			request.HistoryBatches = nil
			commit, err := host.ImportWorkflowExecution(ctx, request)
			check(err)
			if commit.EventsApplied || len(commit.Token) != 0 {
				t.Fatalf("invalid commit %v", commit)
			}
			verify("1|4")
			const persisted = `SELECT e.run_id=uuid_send(:'rid'::uuid),e.db_record_version,e.next_event_id,e.last_write_version,c.last_write_version,md5(e.data),md5(e.state),md5(c.data) FROM executions e JOIN current_executions c ON c.run_id=e.run_id WHERE c.workflow_id=:'wid';`
			committed := query(persisted)
			if !strings.HasPrefix(committed, "t|2|6|1|1|") || query(nodes) != physical {
				t.Fatalf("unexpected committed state %s", committed)
			}
			crash(second)
			duplicate, err := host.ImportWorkflowExecution(ctx, request)
			if duplicate != nil || status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != "duplicate task, completing it" || query(persisted) != committed || query(nodes) != physical {
				t.Fatalf("cold commit replay after overlap: %v", err)
			}
			t.Logf("%s durable nodes %s execution %s", label, physical, committed)
			got := read(target)
			if len(got.HistoryBatches) != 4 || fmt.Sprint(got.HistoryNodeIds) != "[1 3 4 5]" {
				t.Fatalf("cold nodes %v", got.HistoryNodeIds)
			}
			for i, batch := range got.HistoryBatches {
				if !proto.Equal(batch, raw.HistoryBatches[i]) {
					t.Fatalf("cold batch %d changed", i)
				}
			}
			verify("1|4")
			t.Logf("interrupted import %s -> %s run=%s exact cold nodes %v", first, second, target.RunId, got.HistoryNodeIds)
		}
		finish("overlap race")

		// Fresh target, no duplicate replay to refresh the original prefix token.
		rejectFirst := func(receiver, label string) {
			t.Helper()
			crash(first)
			target = &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()}
			request = &historyservice.ImportWorkflowExecutionRequest{NamespaceId: ns, Execution: target, VersionHistory: raw.VersionHistory}
			stage(0, 2, true, 4, "0|2")
			prefix := bytes.Clone(request.Token)
			original := stagedDigest()
			crash(receiver)
			request.HistoryBatches = raw.HistoryBatches[1:]
			resp, err := host.ImportWorkflowExecution(ctx, request)
			checkOverlap(resp, err)
			if stagedDigest() != original || !bytes.Equal(request.Token, prefix) {
				t.Fatal("first overlap changed prefix or token")
			}
			t.Logf("%s run=%s err=%v prefix=%s", label, target.RunId, err, original)
			crash(second)
			if stagedDigest() != original || !bytes.Equal(request.Token, prefix) {
				t.Fatal("prefix or token changed before cold continuation")
			}
			stage(2, 4, true, 6, "0|4")
			finish(label)
		}
		rejectFirst(second, "rejected first")
		if first != second {
			rejectFirst(first, "rejection swap "+first+" -> "+second)
		}
		return
	}
	capture := os.Getenv("HISTORY_IMPORT_PROOF") == "true"
	finishImport := func() {}
	for index, batch := range raw.HistoryBatches {
		if index == 1 {
			prior := servers.PIDs()["history"]
			check(servers.SwapHistory(ctx, second))
			if prior == servers.PIDs()["history"] {
				t.Fatal("import owner did not restart")
			}
			if capture {
				host, finishImport = importCapture(t, ctx, second, "ImportWorkflowExecution", "127.0.0.1:7234", servers.PIDs)
			} else {
				host = connect(second)
			}
		}
		request.HistoryBatches = []*commonpb.DataBlob{batch}
		response, err := host.ImportWorkflowExecution(ctx, request)
		check(err)
		var token struct {
			MutableStateRow []byte
			DBRecordVersion int64
			ExistsInDB      bool
		}
		check(json.Unmarshal(response.Token, &token))
		state := &persistencepb.WorkflowMutableState{}
		check(proto.Unmarshal(token.MutableStateRow, state))
		if !response.EventsApplied || token.DBRecordVersion != 1 || token.ExistsInDB || state.GetExecutionState().GetRunId() != target.RunId || state.NextEventId != int64(index+3) {
			t.Fatalf("bad stage %d: %v", index, state)
		}
		verify(fmt.Sprintf("0|%d", index+1))
		request.Token = response.Token
	}
	request.HistoryBatches = nil
	response, err := host.ImportWorkflowExecution(ctx, request)
	check(err)
	if len(response.Token) != 0 || response.EventsApplied {
		t.Fatalf("bad commit: %v", response)
	}
	verify("1|2")
	finishImport()
	check(servers.SwapHistory(ctx, first))
	host = connect(first)
	imported := read(target)
	if len(imported.HistoryBatches) != len(raw.HistoryBatches) {
		t.Fatal("incorrect imported batch count")
	}
	for index, batch := range raw.HistoryBatches {
		if !proto.Equal(batch, imported.HistoryBatches[index]) || imported.HistoryNodeIds[index] != raw.HistoryNodeIds[index] {
			t.Fatalf("changed node %d", index)
		}
	}
	initial := imported.VersionHistory.Items[0].Version
	if initial != 1 || imported.HistoryNodeIds[1] != 3 {
		t.Fatalf("unexpected root %v", imported)
	}
	stored := func() string {
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+target.RunId)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT db_record_version,next_event_id,last_write_version,md5(data),md5(state) FROM executions WHERE run_id=uuid_send(:'rid'::uuid);`)
		output, err := cmd.CombinedOutput()
		check(err)
		return strings.TrimSpace(string(output))
	}
	stageExisting := func(version, id int64, apply, flush bool) []byte {
		t.Helper()
		batch := &historypb.History{}
		check(proto.Unmarshal(raw.HistoryBatches[1].Data, batch))
		batch.Events[0].Version = version
		batch.Events[0].EventId = id
		data, err := proto.Marshal(batch)
		check(err)
		request.Token = nil
		request.VersionHistory = &historyspb.VersionHistory{Items: []*historyspb.VersionHistoryItem{{EventId: 2, Version: initial}, {EventId: id, Version: version}}}
		if version == initial {
			request.VersionHistory = imported.VersionHistory
		}
		request.HistoryBatches = []*commonpb.DataBlob{{EncodingType: raw.HistoryBatches[1].EncodingType, Data: data}}
		before := stored()
		resp, err := host.ImportWorkflowExecution(ctx, request)
		if id > 3 {
			if status.Code(err) != codes.Aborted || status.Convert(err).Message() != "Resend events due to out of order delivery" {
				t.Fatalf("gap: %v", err)
			}
		} else {
			check(err)
			var envelope struct {
				ExistsInDB      bool
				DBRecordVersion int64
				DBHistorySize   int64
			}
			check(json.Unmarshal(resp.Token, &envelope))
			if !envelope.ExistsInDB || envelope.DBRecordVersion < 1 || envelope.DBHistorySize <= 0 || resp.EventsApplied != apply {
				t.Fatalf("unexpected stage %d: %+v applied=%v", version, envelope, resp.EventsApplied)
			}
		}
		if (stored() != before) != flush {
			t.Fatalf("unexpected stage mutation, expected flush=%v", flush)
		}
		return resp.GetToken()
	}
	stage := func(version, id int64, apply bool) []byte {
		return stageExisting(version, id, apply, false)
	}
	commit := func(token []byte) {
		t.Helper()
		request.Token, request.HistoryBatches = token, nil
		resp, err := host.ImportWorkflowExecution(ctx, request)
		check(err)
		if len(resp.Token) != 0 || resp.EventsApplied {
			t.Fatalf("unexpected commit: %v", resp)
		}
	}
	before := stored()
	commit(stage(initial, 3, false))
	stage(21, 4, false)
	verify("1|2")
	if stored() != before {
		t.Fatal("duplicate or gap changed execution")
	}
	versions := []int64{initial}
	for index, version := range []int64{21, 11, 31} {
		token := stage(version, 3, true)
		verify(fmt.Sprintf("1|%d", index+3))
		check(servers.SwapHistory(ctx, second))
		host = connect(second)
		commit(token)
		if version != 11 {
			before := stored()
			commit(token)
			if stored() != before {
				t.Fatal("duplicate commit changed execution")
			}
		}
		check(servers.SwapHistory(ctx, first))
		host = connect(first)
		versions = append(versions, version)
		current := read(target)
		want := max(version, int64(21))
		if items := current.VersionHistory.Items; items[len(items)-1].Version != want {
			t.Fatalf("wrong current branch: %v", items)
		}
		for _, previous := range versions {
			page, err := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: target, StartEventId: 3, StartEventVersion: previous, EndEventId: 3, EndEventVersion: previous, MaximumPageSize: 100}})
			check(err)
			if len(page.Response.HistoryBatches) != 1 || page.Response.HistoryNodeIds[0] != 3 {
				t.Fatalf("missing version %d: %v", previous, page)
			}
			got, expected := &historypb.History{}, &historypb.History{}
			check(proto.Unmarshal(page.Response.HistoryBatches[0].Data, got))
			check(proto.Unmarshal(raw.HistoryBatches[1].Data, expected))
			expected.Events[0].Version = previous
			if !proto.Equal(got, expected) {
				t.Fatalf("changed version %d: %v", previous, got)
			}
		}
		verify(fmt.Sprintf("1|%d", index+3))
		row := stored()
		if !strings.HasPrefix(row, fmt.Sprintf("%d|4|%d|", index+3, want)) {
			t.Fatalf("unexpected record version, next event or last write version: %s", row)
		}
		t.Logf("existing import %s -> %s version=%d current=%d preserved=%v SQL=%s", first, second, version, want, versions, row)
	}
	before = stored()
	commit(stage(11, 3, false))
	verify("1|5")
	if stored() != before {
		t.Fatal("replaying a noncurrent branch changed the execution")
	}
	var checkLiveFrontend func(string)
	swap := func(impl string) {
		check(servers.SwapHistory(ctx, impl))
		host = connect(impl)
		if checkLiveFrontend != nil {
			checkLiveFrontend("history-" + impl)
		}
	}
	currentRun := func(run *commonpb.WorkflowExecution, version int64) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "wid="+run.WorkflowId, "-v", "rid="+run.RunId)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT run_id=uuid_send(:'rid'::uuid),last_write_version FROM current_executions WHERE workflow_id=:'wid';`)
		output, err := cmd.CombinedOutput()
		check(err)
		if strings.TrimSpace(string(output)) != fmt.Sprintf("t|%d", version) {
			t.Fatalf("wrong current run: expected %s version %d, got %s", run.RunId, version, output)
		}
	}
	retry := func(token []byte, code codes.Code, message string) {
		t.Helper()
		before := stored()
		request.Token, request.HistoryBatches = token, nil
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		_, err := host.ImportWorkflowExecution(attempt, request)
		if status.Code(err) != code || status.Convert(err).Message() != message || stored() != before {
			t.Fatalf("retry: %v before=%s after=%s", err, before, stored())
		}
	}
	left := stage(41, 3, true)
	right := stage(51, 3, true)
	swap(second)
	commit(left)
	const stale = "lockAndCheckExecution failed. DBRecordVersion expected: 5, actually 6."
	retry(right, codes.Unavailable, stale)
	currentRun(target, 41)
	swap(first)
	retry(right, codes.Unavailable, stale)
	verify("1|7")
	currentRun(target, 41)
	commit(stage(51, 3, true))
	currentRun(target, 51)
	verify("1|8")
	primary := target
	stageRun := func(version int64, batches []*commonpb.DataBlob) {
		target = &commonpb.WorkflowExecution{WorkflowId: primary.WorkflowId, RunId: uuid.NewString()}
		request.Execution = target
		request.Token = nil
		request.VersionHistory = &historyspb.VersionHistory{Items: []*historyspb.VersionHistoryItem{{EventId: 3, Version: version}}}
		if len(batches) == 1 {
			request.VersionHistory.Items[0].EventId = 2
		}
		for _, blob := range batches {
			batch := &historypb.History{}
			check(proto.Unmarshal(blob.Data, batch))
			for _, event := range batch.Events {
				event.Version = version
			}
			data, err := proto.Marshal(batch)
			check(err)
			request.HistoryBatches = []*commonpb.DataBlob{{EncodingType: blob.EncodingType, Data: data}}
			resp, err := host.ImportWorkflowExecution(ctx, request)
			check(err)
			request.Token = resp.Token
		}
		verify(fmt.Sprintf("0|%d", len(batches)))
	}
	compete := func(version int64) *commonpb.WorkflowExecution {
		stageRun(version, raw.HistoryBatches)
		swap(second)
		commit(request.Token)
		verify("1|2")
		swap(first)
		if version == 11 {
			retry(request.Token, codes.OK, "")
			currentRun(primary, 51)
		} else {
			retry(request.Token, codes.AlreadyExists, "duplicate task, completing it")
			currentRun(target, version)
		}
		verify("1|2")
		return target
	}
	older := compete(11)
	newer := compete(71)
	target, request.Execution = primary, primary
	versions = append(versions, 41, 51)
	for _, version := range []int64{61, 81, 101} {
		var late []byte
		if version == 101 {
			late = stage(91, 3, true)
		}
		token := stage(version, 3, true)
		swap(second)
		commit(token)
		if late != nil {
			commit(late)
			versions = append(versions, 91)
		}
		swap(first)
		retry(token, codes.OK, "")
		if version == 61 {
			currentRun(newer, 71)
			verify("1|9")
		} else if version == 81 {
			currentRun(primary, 81)
			verify("1|10")
		} else {
			currentRun(primary, 101)
			verify("1|12")
		}
		for index, run := range []*commonpb.WorkflowExecution{primary, older, newer} {
			page := read(run)
			items := page.VersionHistory.Items
			if len(page.HistoryBatches) != 2 || items[len(items)-1].Version != []int64{version, 11, 71}[index] {
				t.Fatalf("compete %d run=%s nodes=%v history=%v", version, run.RunId, page.HistoryNodeIds, items)
			}
		}
		versions = append(versions, version)
		for _, previous := range versions {
			page, err := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: primary, StartEventId: 3, StartEventVersion: previous, EndEventId: 3, EndEventVersion: previous, MaximumPageSize: 100}})
			check(err)
			if len(page.Response.HistoryBatches) != 1 {
				t.Fatalf("missing branch %d after %d", previous, version)
			}
			got, expected := &historypb.History{}, &historypb.History{}
			check(proto.Unmarshal(page.Response.HistoryBatches[0].Data, got))
			check(proto.Unmarshal(raw.HistoryBatches[1].Data, expected))
			expected.Events[0].Version = previous
			if !proto.Equal(got, expected) {
				t.Fatalf("lost branch %d after %d: %v", previous, version, got)
			}
		}
		t.Logf("compete %s -> %s version=%d SQL=%s", first, second, version, stored())
	}
	primary = &commonpb.WorkflowExecution{WorkflowId: uuid.NewString()}
	var owner *commonpb.WorkflowExecution
	var ownerVersion int64
	var ownerRunning bool
	checkRun := func(run *commonpb.WorkflowExecution, version, terminatedBy int64, open bool) {
		t.Helper()
		page := read(run)
		want := 2
		if open {
			want = 1
		}
		if len(page.HistoryBatches) != want || page.HistoryNodeIds[0] != 1 {
			t.Fatalf("run %s nodes %v, want %d", run.RunId, page.HistoryNodeIds, want)
		}
		for index, blob := range page.HistoryBatches {
			got, expected := &historypb.History{}, &historypb.History{}
			check(proto.Unmarshal(blob.Data, got))
			check(proto.Unmarshal(raw.HistoryBatches[index].Data, expected))
			for _, event := range expected.Events {
				event.Version = version
			}
			if index == 0 || terminatedBy == 0 {
				if !proto.Equal(got, expected) {
					t.Fatalf("changed imported events: %v", got)
				}
				continue
			}
			if len(got.Events) != 1 || page.HistoryNodeIds[index] != 3 {
				t.Fatalf("bad suppression batch: %v", got)
			}
			event := got.Events[0]
			attr := event.GetWorkflowExecutionTerminatedEventAttributes()
			payloads := attr.GetDetails().GetPayloads()
			if event.EventId != 3 || event.Version != version || attr.GetIdentity() != "history-service" || attr.GetReason() != "Terminate Workflow Due To Version Conflict." || len(payloads) != 1 || string(payloads[0].Metadata["encoding"]) != "json/plain" || string(payloads[0].Data) != fmt.Sprintf(`"terminated by version: %d"`, terminatedBy) {
				t.Fatalf("bad suppression event: %v", event)
			}
		}
	}
	for _, test := range []struct {
		version int64
		running bool
	}{{1, true}, {1, true}, {11, true}, {1, false}, {21, false}, {1, true}, {31, true}} {
		batches := raw.HistoryBatches
		if test.running {
			batches = batches[:1]
		}
		stageRun(test.version, batches)
		swap(second)
		commit(request.Token)
		wins := test.version > ownerVersion
		open := wins && test.running
		want := "1|2"
		if open {
			want = "1|1"
		}
		verify(want)
		swap(first)
		var terminatedBy int64
		if wins {
			retry(request.Token, codes.AlreadyExists, "duplicate task, completing it")
			if ownerRunning {
				checkRun(owner, ownerVersion, test.version, false)
			} else if owner != nil {
				checkRun(owner, ownerVersion, 0, false)
			}
			owner, ownerVersion, ownerRunning = target, test.version, open
		} else {
			retry(request.Token, codes.OK, "")
			checkRun(owner, ownerVersion, 0, ownerRunning)
			if test.running {
				terminatedBy = ownerVersion
			}
		}
		currentRun(owner, ownerVersion)
		checkRun(target, test.version, terminatedBy, open)
		t.Logf("running %s -> %s version=%d open=%v owner=%d SQL=%s", first, second, test.version, open, ownerVersion, stored())
	}
	queue := uuid.NewString()
	startRequest := &wf.StartWorkflowExecutionRequest{
		Namespace: name, WorkflowId: queue, RequestId: queue, WorkflowType: &commonpb.WorkflowType{Name: "started"},
		TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, WorkflowTaskTimeout: durationpb.New(120 * time.Second),
	}
	// Frontend may still have a connection to the previous History process.
	started, err := service.StartWorkflowExecution(ctx, startRequest)
	for deadline := time.Now().Add(30 * time.Second); status.Code(err) == codes.Unavailable && time.Now().Before(deadline); {
		time.Sleep(250 * time.Millisecond)
		started, err = service.StartWorkflowExecution(ctx, startRequest)
	}
	check(err)
	task, err := service.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: &taskqueuepb.TaskQueue{Name: queue}, Identity: "import-worker"})
	check(err)
	if task.GetWorkflowExecution().GetRunId() != started.RunId || task.StartedEventId != 3 {
		t.Fatalf("unexpected task %v", task)
	}
	prefix := read(task.WorkflowExecution)
	if len(prefix.HistoryBatches) != 2 {
		t.Fatalf("unexpected started nodes %v", prefix.HistoryNodeIds)
	}
	buffer := func(run *commonpb.WorkflowExecution) string {
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", database, "-v", "rid="+run.RunId)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex') FROM buffered_events WHERE run_id=uuid_send(:'rid'::uuid) ORDER BY id;`)
		output, err := cmd.CombinedOutput()
		check(err)
		return strings.TrimSpace(string(output))
	}
	checkStarted := func(run *commonpb.WorkflowExecution, version, winner int64, signals []*historypb.HistoryEvent) {
		t.Helper()
		page := read(run)
		nodes := "[1 3]"
		last := int64(3)
		if winner != 0 || len(signals) > 0 {
			nodes = "[1 3 4]"
			last = 5 + int64(len(signals))
		}
		items := page.VersionHistory.Items
		if fmt.Sprint(page.HistoryNodeIds) != nodes || len(page.HistoryBatches) != len(page.HistoryNodeIds) || len(items) != 1 || items[0].Version != version || items[0].EventId != last {
			t.Fatalf("run %s nodes=%v versions=%v", run.RunId, page.HistoryNodeIds, items)
		}
		for i, blob := range prefix.HistoryBatches {
			got, want := &historypb.History{}, &historypb.History{}
			check(proto.Unmarshal(blob.Data, want))
			check(proto.Unmarshal(page.HistoryBatches[i].Data, got))
			for _, event := range want.Events {
				event.Version = version
			}
			if !proto.Equal(got, want) {
				t.Fatalf("started prefix changed: %v", got)
			}
		}
		if winner == 0 && len(signals) == 0 {
			return
		}
		got := &historypb.History{}
		check(proto.Unmarshal(page.HistoryBatches[2].Data, got))
		want := &historypb.History{Events: []*historypb.HistoryEvent{{
			EventId: 4, Version: version, EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED,
			Attributes: &historypb.HistoryEvent_WorkflowTaskFailedEventAttributes{WorkflowTaskFailedEventAttributes: &historypb.WorkflowTaskFailedEventAttributes{
				ScheduledEventId: 2, StartedEventId: 3, Cause: enumspb.WORKFLOW_TASK_FAILED_CAUSE_FAILOVER_CLOSE_COMMAND, Identity: "history-service",
			}},
		}}}
		for index, signal := range signals {
			event := proto.Clone(signal).(*historypb.HistoryEvent)
			event.EventId = 5 + int64(index)
			want.Events = append(want.Events, event)
		}
		want.Events = append(want.Events, &historypb.HistoryEvent{
			EventId: last, Version: version, EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
			Attributes: &historypb.HistoryEvent_WorkflowExecutionTerminatedEventAttributes{WorkflowExecutionTerminatedEventAttributes: &historypb.WorkflowExecutionTerminatedEventAttributes{
				Reason: "Terminate Workflow Due To Version Conflict.", Identity: "history-service",
				Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(fmt.Sprintf(`"terminated by version: %d"`, winner))}}},
			}},
		})
		if winner == 0 && len(signals) > 0 {
			startBatch := &historypb.History{}
			check(proto.Unmarshal(prefix.HistoryBatches[0].Data, startBatch))
			scheduled := startBatch.Events[1]
			scheduled.EventId, scheduled.EventTime = last, nil
			want.Events[len(want.Events)-1] = scheduled
		}
		for i, event := range got.Events {
			if i >= len(want.Events) || event.TaskId <= 0 || !event.EventTime.IsValid() {
				t.Fatalf("unexpected suppression event %v", event)
			}
			want.Events[i].TaskId = event.TaskId
			if want.Events[i].EventTime == nil {
				want.Events[i].EventTime = event.EventTime
			}
		}
		if !proto.Equal(got, want) || buffer(run) != "" {
			t.Fatalf("suppression got %v want %v or uncleared buffer", got, want)
		}
	}
	primary = &commonpb.WorkflowExecution{WorkflowId: uuid.NewString()}
	var loser *adminservice.GetWorkflowExecutionRawHistoryResponse
	var copies []*commonpb.DataBlob
	var cursor []byte
	type reverseCursor struct {
		token []byte
		left  int
	}
	var reverseEvents []*historypb.HistoryEvent
	var beforeRetry, beforeTakeover reverseCursor
	// Reverse reads follow the execution's committed transaction chain. A
	// failed duplicate create can append a newer raw node without moving it.
	reverse := func(run *commonpb.WorkflowExecution, from reverseCursor) reverseCursor {
		t.Helper()
		var firstPage reverseCursor
		if len(from.token) == 0 {
			from.left = len(reverseEvents)
		}
		for page := 1; page <= len(reverseEvents)+1; page++ {
			out, err := host.GetWorkflowExecutionHistoryReverse(ctx, &historyservice.GetWorkflowExecutionHistoryReverseRequest{
				NamespaceId: ns, Request: &wf.GetWorkflowExecutionHistoryReverseRequest{Namespace: name, Execution: run, MaximumPageSize: 1, NextPageToken: from.token},
			})
			check(err)
			events := out.GetResponse().GetHistory().GetEvents()
			for _, event := range events {
				from.left--
				if from.left < 0 || !proto.Equal(event, reverseEvents[from.left]) {
					t.Fatalf("reverse page %d unexpected event %v, remaining=%d", page, event, from.left)
				}
			}
			from.token = out.GetResponse().GetNextPageToken()
			if page == 1 {
				firstPage = from
			}
			if len(from.token) == 0 {
				if from.left != 0 {
					t.Fatalf("reverse ended with %d events missing", from.left)
				}
				return firstPage
			}
		}
		t.Fatal("reverse cursor failed to terminate")
		return reverseCursor{}
	}
	pageAt := func(run *commonpb.WorkflowExecution, token []byte) *adminservice.GetWorkflowExecutionRawHistoryV2Response {
		t.Helper()
		out, err := host.GetWorkflowExecutionRawHistoryV2(ctx, &historyservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Request: &adminservice.GetWorkflowExecutionRawHistoryV2Request{
			NamespaceId: ns, Execution: run, StartEventVersion: 1, EndEventId: 6, EndEventVersion: 1, MaximumPageSize: 1, NextPageToken: token,
		}})
		check(err)
		if !proto.Equal(out.Response.VersionHistory, loser.VersionHistory) {
			t.Fatalf("V2 branch changed: %v", out.Response.VersionHistory)
		}
		return out.Response
	}
	resume := func(run *commonpb.WorkflowExecution, token []byte, want *commonpb.DataBlob) {
		t.Helper()
		seen := false
		for pages := 0; len(token) > 0 && pages < 8; pages++ {
			page := pageAt(run, token)
			if len(page.HistoryBatches) != 0 || len(page.HistoryNodeIds) != 0 {
				if seen || fmt.Sprint(page.HistoryNodeIds) != "[4]" || len(page.HistoryBatches) != 1 || !proto.Equal(page.HistoryBatches[0], want) {
					t.Fatalf("duplicate or stale cursor result: %v", page)
				}
				seen = true
			}
			token = page.NextPageToken
		}
		if !seen || len(token) != 0 {
			t.Fatal("cursor skipped node 4 or failed to terminate")
		}
	}
	// An omitted run ID resolves current only when opening a traversal.
	// Keep the original wire bytes so a restart cannot refresh the cursor.
	public := service
	publicLabel := "go"
	// One process and one public channel span both retries and the takeover.
	const rustAddress = "127.0.0.1:9233"
	check(os.MkdirAll(filepath.Join(os.Getenv("RESULTS"), "namespace-logs"), 0700))
	extra := &restoreCluster{name: "active", config: config, env: append(environment[:len(environment):len(environment)],
		"FRONTEND_GRPC_PORT=9233", "FRONTEND_MEMBERSHIP_PORT=9933", "FRONTEND_HTTP_PORT=9243")}
	process, err := extra.launch(ctx, binaries[cluster.Rust], "reverse-live", "frontend")
	check(err)
	defer func() { check(stopRestoreServer(process)) }()
	check(servers.ExpectSecondFrontend(ctx, rustAddress))
	rustConn, err := grpc.NewClient("passthrough:///"+rustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	check(err)
	defer rustConn.Close()
	rustPublic := wf.NewWorkflowServiceClient(rustConn)
	pid := process.Process.Pid
	executable, err := os.Stat(binaries[cluster.Rust])
	check(err)
	checkLiveFrontend = func(phase string) {
		t.Helper()
		actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
		check(err)
		if !os.SameFile(actual, executable) {
			t.Fatalf("unexpected Frontend executable at PID %d", pid)
		}
		t.Logf("live Rust Frontend pid=%d phase=%s History pid=%d", pid, phase, servers.PIDs()["history"])
	}
	withRustFrontend := func(phase string, compare func()) {
		t.Helper()
		checkLiveFrontend(phase)
		public, publicLabel = rustPublic, "rust"
		defer func() { public, publicLabel = service, "go" }()
		compare()
	}
	implicitPage := func(run *commonpb.WorkflowExecution, token []byte) (*wf.GetWorkflowExecutionHistoryReverseResponse, error) {
		t.Helper()
		req := &wf.GetWorkflowExecutionHistoryReverseRequest{Namespace: name, Execution: run, MaximumPageSize: 1, NextPageToken: token}
		out, directErr := host.GetWorkflowExecutionHistoryReverse(ctx, &historyservice.GetWorkflowExecutionHistoryReverseRequest{
			NamespaceId: ns, Request: req,
		})
		// A live Frontend may still be reconnecting to the replaced History.
		wait, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		var remote peer.Peer
		page, err := public.GetWorkflowExecutionHistoryReverse(wait, req, grpc.Peer(&remote))
		for status.Code(err) == codes.Unavailable && wait.Err() == nil {
			time.Sleep(250 * time.Millisecond)
			page, err = public.GetWorkflowExecutionHistoryReverse(wait, req, grpc.Peer(&remote))
		}
		address := cluster.FrontendAddress
		if publicLabel == "rust" {
			address = rustAddress
		}
		if remote.Addr == nil || remote.Addr.String() != address || status.Code(err) != status.Code(directErr) || status.Convert(err).Message() != status.Convert(directErr).Message() || !proto.Equal(page, out.GetResponse()) {
			t.Fatalf("%s Frontend peer=%v page=%v err=%v, direct page=%v err=%v", publicLabel, remote.Addr, page, err, out.GetResponse(), directErr)
		}
		t.Logf("paired %s Frontend %s implicit=%t continuation=%t status=%s", publicLabel, address, run.RunId == "", len(token) != 0, status.Code(err))
		return page, err
	}
	openCurrent := func(owner *commonpb.WorkflowExecution, version int64) []byte {
		t.Helper()
		currentRun(owner, version)
		page, err := implicitPage(&commonpb.WorkflowExecution{WorkflowId: owner.WorkflowId}, nil)
		check(err)
		branch := read(owner)
		want := &historypb.History{}
		check(proto.Unmarshal(branch.HistoryBatches[1].Data, want))
		token := &tokenspb.HistoryContinuation{}
		check(proto.Unmarshal(page.NextPageToken, token))
		if !proto.Equal(page.History, want) || token.RunId != owner.RunId || token.FirstEventId != 1 || token.NextEventId != 2 || len(token.PersistenceToken) == 0 || !bytes.Equal(token.BranchToken, branch.VersionHistory.BranchToken) || !proto.Equal(token.VersionHistoryItem, &historyspb.VersionHistoryItem{EventId: 3, Version: version}) {
			t.Fatalf("implicit reverse owner=%s version=%d page=%v token=%v", owner.RunId, version, page.History, token)
		}
		return bytes.Clone(page.NextPageToken)
	}
	resumeCurrent := func(owner *commonpb.WorkflowExecution, token []byte) {
		t.Helper()
		page, err := implicitPage(&commonpb.WorkflowExecution{WorkflowId: owner.WorkflowId}, token)
		check(err)
		want := &historypb.History{}
		check(proto.Unmarshal(read(owner).HistoryBatches[0].Data, want))
		want.Events[0], want.Events[1] = want.Events[1], want.Events[0]
		if !proto.Equal(page.History, want) || len(page.NextPageToken) != 0 {
			t.Fatalf("implicit reverse suffix for %s got %v want %v", owner.RunId, page, want)
		}
	}
	var tied, incumbent *commonpb.WorkflowExecution
	var oldCursor, newCursor []byte
	checkTakeover := func(winner *commonpb.WorkflowExecution) {
		t.Helper()
		resumeCurrent(incumbent, oldCursor)
		if _, err := implicitPage(winner, oldCursor); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "RunId in the request does not match the NextPageToken." {
			t.Fatalf("old cursor with new run ID: %v", err)
		}
		fresh := openCurrent(winner, 11)
		resumeCurrent(winner, fresh)
		if newCursor == nil {
			newCursor = fresh
		} else {
			resumeCurrent(winner, newCursor)
		}
		t.Logf("implicit reverse retained run %s version 1 and opened run %s version 11", incumbent.RunId, winner.RunId)
	}
	create := func(version int64, wins bool) *commonpb.WorkflowExecution {
		stageRun(version, prefix.HistoryBatches)
		swap(second)
		commit(request.Token)
		if version == 11 && tied != nil {
			checkTakeover(target)
			withRustFrontend("commit", func() { checkTakeover(target) })
			// Exercise the committing reader too, especially Rust reading
			// the three physical copies of node 4 left by Go.
			currentRun(target, version)
			reverse(tied, beforeTakeover)
			reverse(tied, reverseCursor{})
		}
		if !wins {
			verify("1|3")
			checkStarted(target, version, 1, nil)
			loser = read(target)
			for _, blob := range loser.HistoryBatches {
				batch := &historypb.History{}
				check(proto.Unmarshal(blob.Data, batch))
				reverseEvents = append(reverseEvents, batch.Events...)
			}
			beforeRetry = reverse(target, reverseCursor{})
			if len(reverseEvents) != 5 || len(beforeRetry.token) == 0 || beforeRetry.left != 3 {
				t.Fatalf("expected reverse cursor after events 5 and 4, remaining=%d", beforeRetry.left)
			}
			copies = append(copies, loser.HistoryBatches[2])
			for i, node := range []int64{1, 3} {
				page := pageAt(target, cursor)
				if len(page.HistoryNodeIds) != 1 || page.HistoryNodeIds[0] != node || len(page.HistoryBatches) != 1 || !proto.Equal(page.HistoryBatches[0], loser.HistoryBatches[i]) || len(page.NextPageToken) == 0 {
					t.Fatalf("bad prefix cursor: %v", page)
				}
				cursor = page.NextPageToken
			}
		}
		swap(first)
		if wins {
			retry(request.Token, codes.AlreadyExists, "duplicate task, completing it")
			currentRun(target, version)
			verify("1|2")
			checkStarted(target, version, 0, nil)
			return target
		}
		for attempt := 1; attempt <= 2; attempt++ {
			if attempt == 2 {
				swap(first)
			}
			retry(request.Token, codes.OK, "")
			// Go writes another transaction for node 4 before detecting
			// the duplicate create. Rust detects the existing run first.
			if first == cluster.Go {
				verify(fmt.Sprintf("1|%d", 3+attempt))
			} else {
				verify("1|3")
			}
			checkStarted(target, version, 1, nil)
			resumeCurrent(incumbent, oldCursor)
			withRustFrontend(fmt.Sprintf("retry-%d", attempt), func() { resumeCurrent(incumbent, oldCursor) })
			page := read(target)
			if !proto.Equal(page.VersionHistory, loser.VersionHistory) || !proto.Equal(page.HistoryBatches[0], loser.HistoryBatches[0]) || !proto.Equal(page.HistoryBatches[1], loser.HistoryBatches[1]) {
				t.Fatal("retry changed branch or prefix")
			}
			original, replayed := copies[attempt-1], page.HistoryBatches[2]
			copies = append(copies, replayed)
			resume(target, cursor, replayed)
			reverse(target, beforeRetry)
			beforeTakeover = reverse(target, reverseCursor{})
			if len(beforeTakeover.token) == 0 || beforeTakeover.left != 3 {
				t.Fatal("retry changed reverse page boundary")
			}
			if proto.Equal(original, replayed) != (first == cluster.Rust) {
				t.Fatal("unexpected change in raw loser batch on retry")
			}
			if first == cluster.Go {
				before, after := &historypb.History{}, &historypb.History{}
				check(proto.Unmarshal(original.Data, before))
				check(proto.Unmarshal(replayed.Data, after))
				for i, event := range before.Events {
					if event.TaskId == after.Events[i].TaskId || proto.Equal(event.EventTime, after.Events[i].EventTime) {
						t.Fatalf("expected regenerated failure and termination metadata: %v", after)
					}
				}
			}
		}
		return target
	}
	queueSignals := func(run *commonpb.WorkflowExecution) []*historypb.HistoryEvent {
		ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString()}
		for i, id := range ids {
			_, err := host.SignalWorkflowExecution(ctx, &historyservice.SignalWorkflowExecutionRequest{
				NamespaceId:   ns,
				SignalRequest: &wf.SignalWorkflowExecutionRequest{Namespace: name, WorkflowExecution: run, SignalName: fmt.Sprintf("buffered-%d", i), Identity: "sender", RequestId: id},
			})
			check(err)
		}
		verify("1|2")
		var events []*historypb.HistoryEvent
		for _, row := range strings.Fields(buffer(run)) {
			data, err := hex.DecodeString(row)
			check(err)
			pending := &historypb.History{}
			check(proto.Unmarshal(data, pending))
			events = append(events, pending.Events...)
		}
		if len(events) != len(ids) {
			t.Fatalf("expected three buffered signals, got %v", events)
		}
		for i, signal := range events {
			attr := signal.GetWorkflowExecutionSignaledEventAttributes()
			if signal.Version != 1 || signal.EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED || attr.GetSignalName() != fmt.Sprintf("buffered-%d", i) || attr.GetIdentity() != "sender" || attr.GetRequestId() != ids[i] {
				t.Fatalf("unexpected buffered event %v", signal)
			}
		}
		return events
	}
	incumbent = create(1, true)
	oldCursor = openCurrent(incumbent, 1)
	withRustFrontend("initial", func() {
		if !bytes.Equal(oldCursor, openCurrent(incumbent, 1)) {
			t.Fatal("public Frontends returned different original cursors")
		}
	})
	signals := queueSignals(incumbent)
	saved := buffer(incumbent)
	tied = create(1, false)
	currentRun(incumbent, 1)
	checkStarted(incumbent, 1, 0, nil)
	if buffer(incumbent) != saved {
		t.Fatal("losing import modified incumbent buffer")
	}
	winner := create(11, true)
	checkTakeover(winner)
	withRustFrontend("restart", func() { checkTakeover(winner) })
	reverse(tied, beforeRetry)
	reverse(tied, beforeTakeover)
	reverse(tied, reverseCursor{})
	t.Logf("reverse %s -> %s retained original events 5..1 through retries and takeover", first, second)
	checkStarted(incumbent, 1, 11, signals)
	checkStarted(tied, 1, 1, nil)
	resume(tied, cursor, copies[2])
	if !proto.Equal(copies[2], read(tied).HistoryBatches[2]) {
		t.Fatal("takeover changed the replayed loser batch")
	}
	t.Logf("started %s -> %s owner=%s buffered signals flushed once", first, second, winner.RunId)
	primary = &commonpb.WorkflowExecution{WorkflowId: uuid.NewString()}
	fork := create(1, true)
	signals = queueSignals(fork)
	token := stageExisting(11, 3, true, true)
	verify("1|4")
	currentRun(fork, 1)
	checkStarted(fork, 1, 0, signals)
	flushed := read(fork).HistoryBatches[2]
	checkFork := func() {
		t.Helper()
		currentRun(fork, 11)
		verify("1|4")
		page := read(fork)
		items := page.VersionHistory.Items
		if buffer(fork) != "" || fmt.Sprint(page.HistoryNodeIds) != "[1 3]" || len(page.HistoryBatches) != 2 || len(items) != 2 || items[0].EventId != 2 || items[0].Version != 1 || items[1].EventId != 3 || items[1].Version != 11 {
			t.Fatalf("bad fork nodes=%v items=%v or retained buffer", page.HistoryNodeIds, items)
		}
		for i, blob := range []*commonpb.DataBlob{prefix.HistoryBatches[0], raw.HistoryBatches[1]} {
			got, want := &historypb.History{}, &historypb.History{}
			check(proto.Unmarshal(blob.Data, want))
			check(proto.Unmarshal(page.HistoryBatches[i].Data, got))
			if i == 1 {
				want.Events[0].Version = 11
			}
			if !proto.Equal(got, want) {
				t.Fatalf("fork batch %d got %v want %v", i, got, want)
			}
		}
		old, err := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: fork, StartEventId: 3, StartEventVersion: 1, EndEventId: 8, EndEventVersion: 1, MaximumPageSize: 100}})
		check(err)
		if fmt.Sprint(old.Response.HistoryNodeIds) != "[3 4]" || len(old.Response.HistoryBatches) != 2 || !proto.Equal(old.Response.HistoryBatches[1], flushed) {
			t.Fatalf("lost original task start: %v", old.Response)
		}
		got, want := &historypb.History{}, &historypb.History{}
		check(proto.Unmarshal(old.Response.HistoryBatches[0].Data, got))
		check(proto.Unmarshal(prefix.HistoryBatches[1].Data, want))
		if !proto.Equal(got, want) {
			t.Fatalf("changed original task start: %v", got)
		}
	}
	swap(second)
	commit(token)
	checkFork()
	swap(first)
	retry(token, codes.OK, "")
	checkFork()
	t.Logf("buffered fork %s -> %s preserved original task and replaced buffer", first, second)

	// Redrive the exact source blobs into an independent passive database.
	// Only the namespace is shared between clusters, so no stream can race
	// these deliveries of the imported run.
	t.Chdir("../..")
	check(os.MkdirAll(filepath.Join(os.Getenv("RESULTS"), "namespace-logs"), 0700))
	t.Setenv("RESTORE_RUST_PEERS", "go")
	if second == cluster.Rust {
		t.Setenv("RESTORE_RUST_PEERS", "history")
	}
	standby := &restoreCluster{name: "standby"}
	defer standby.close()
	check(standby.start(ctx, 1000))
	active := op.NewOperatorServiceClient(frontend)
	_, err = active.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{FrontendAddress: standby.address, EnableRemoteClusterConnection: true, EnableReplication: true})
	check(err)
	_, err = standby.operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{FrontendAddress: cluster.FrontendAddress, EnableRemoteClusterConnection: true, EnableReplication: true})
	check(err)
	replicaName := "redrive-" + uuid.NewString()
	check(awaitRestore(ctx, "register redrive namespace", func(ctx context.Context) error {
		_, err := service.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
			Namespace: replicaName, IsGlobalNamespace: true, ActiveClusterName: "active",
			Clusters:                         []*replicationpb.ClusterReplicationConfig{{ClusterName: "active"}, {ClusterName: "standby"}},
			WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
		})
		return err
	}))
	check(standby.waitState(ctx, replicaName, enumspb.NAMESPACE_STATE_REGISTERED, ""))
	desc, err := standby.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: replicaName})
	check(err)
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	check(err)
	defer conn.Close()
	host, ns = historyservice.NewHistoryServiceClient(conn), desc.NamespaceInfo.Id
	database, target = "global_standby", tied
	deliveryHost := host
	standbyPID := standby.peers[0].Process.Pid
	deliver := func(ctx context.Context, blob *commonpb.DataBlob) error {
		var remote peer.Peer
		_, err := deliveryHost.ReplicateEventsV2(ctx, &historyservice.ReplicateEventsV2Request{NamespaceId: ns, WorkflowExecution: tied, VersionHistoryItems: loser.VersionHistory.Items, Events: blob}, grpc.Peer(&remote))
		if err != nil || !capture {
			return err
		}
		if remote.Addr == nil || remote.Addr.String() != "127.0.0.1:8234" {
			t.Fatalf("unexpected ReplicateEventsV2 peer %v", remote.Addr)
		}
		binary, err := verifiedExecutable(standbyPID, second)
		check(err)
		listeners, err := exec.CommandContext(ctx, "ss", "-H", "-ltnp", "sport = :8234").CombinedOutput()
		check(err)
		if bytes.Count(listeners, []byte("pid=")) != 1 || !bytes.Contains(listeners, []byte(fmt.Sprintf("pid=%d,", standbyPID))) {
			t.Fatalf("unexpected standby listener for pid=%d: %s", standbyPID, listeners)
		}
		t.Logf("ReplicateEventsV2 OK standby=%s peer=%s pid=%d binary=%s", second, remote.Addr, standbyPID, binary)
		return nil
	}
	check(awaitRestore(ctx, "passive start", func(ctx context.Context) error { return deliver(ctx, loser.HistoryBatches[0]) }))
	finishReplication := func() {}
	if capture {
		deliveryHost, finishReplication = importCapture(t, ctx, second, "ReplicateEventsV2", "127.0.0.1:8234", func() map[string]int {
			group := standby.peers[len(standby.peers)-1].Process.Pid
			return map[string]int{"frontend": standby.frontend.Process.Pid, "worker": group, "matching": group, "history": standby.peers[0].Process.Pid}
		})
	}
	check(deliver(ctx, loser.HistoryBatches[1]))
	var passiveRow string
	var passiveBranch *historyspb.VersionHistory
	for i, blob := range copies {
		check(deliver(ctx, blob))
		currentRun(tied, 1)
		verify("1|3")
		checkStarted(tied, 1, 1, nil)
		page := read(tied)
		if i == 0 {
			passiveRow, passiveBranch = stored(), page.VersionHistory
		} else if stored() != passiveRow || !proto.Equal(passiveBranch, page.VersionHistory) {
			t.Fatalf("passive retry %d changed execution or branch", i)
		}
		if !proto.Equal(page.HistoryBatches[2], copies[0]) {
			t.Fatalf("passive retry %d replaced original suppression batch", i)
		}
	}
	finishReplication()
	t.Logf("%s retries -> %s passive retained original events", first, second)
}

// The test forwards the received request to History and stops the relay
// after observing the SQL commit. Never send the upstream reply downstream.
type importRelay struct {
	historyservice.UnimplementedHistoryServiceServer
	incoming chan *historyservice.ImportWorkflowExecutionRequest
}

func (r *importRelay) ImportWorkflowExecution(ctx context.Context, req *historyservice.ImportWorkflowExecutionRequest) (*historyservice.ImportWorkflowExecutionResponse, error) {
	select {
	case r.incoming <- req:
	case <-ctx.Done():
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

type importRoute struct {
	sent     chan struct{}
	original *historyservice.ImportWorkflowExecutionRequest
	trace    []string
}

func (route *importRoute) client(t *testing.T, defaults bool) historyservice.HistoryServiceClient {
	monitor := static.NewMonitor(map[primitives.ServiceName]static.Hosts{
		primitives.HistoryService: static.SingleLocalHost("127.0.0.1:7334"),
	})
	monitor.Start()
	resolver, err := monitor.GetResolver(primitives.HistoryService)
	if err != nil {
		t.Fatal(err)
	}
	raw := historyclient.NewClient(dynamicconfig.NewNoopCollection(), resolver, log.NewNoopLogger(), 4, route, historyclient.DefaultTimeout)
	t.Cleanup(raw.(interface{ Stop() }).Stop)
	if defaults {
		dc := dynamicconfig.NewNoopCollection()
		policy := common.CreateHistoryClientRetryPolicy(dynamicconfig.RetryUnboundedOnSystemResourceExhausted.Get(dc))
		return historyclient.NewRetryableClient(raw, policy, common.IsServiceClientTransientError)
	}
	policy := backoff.NewExponentialRetryPolicy(250 * time.Millisecond).WithMaximumInterval(2 * time.Second).WithMaximumAttempts(48).WithExpirationInterval(85 * time.Second)
	return historyclient.NewRetryableClient(raw, policy, common.IsServiceClientTransientError)
}

func (route *importRoute) CreateHistoryGRPCConnection(address string) *grpc.ClientConn {
	const owner = "127.0.0.1:7234"
	const peerAddress = "127.0.0.1:7334"
	observe := func(ctx context.Context, method string, input, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		request, importing := input.(*historyservice.ImportWorkflowExecutionRequest)
		if !importing {
			return invoke(ctx, method, input, reply, conn, opts...)
		}
		if !proto.Equal(request, route.original) || len(route.trace) >= 96 {
			return status.Error(codes.InvalidArgument, "changed import or wire budget exhausted")
		}
		var remote peer.Peer
		err := invoke(ctx, method, input, reply, conn, append(opts, grpc.Peer(&remote))...)
		if status.Code(err) != codes.Unavailable && (remote.Addr == nil || remote.Addr.String() != address) {
			return status.Error(codes.InvalidArgument, "wrong import peer")
		}
		if status.Code(err) == codes.Aborted {
			data := status.Convert(err).Details()
			if len(data) != 1 {
				return status.Error(codes.InvalidArgument, "missing ownership detail")
			}
			hint, ok := data[0].(*details.ShardOwnershipLostFailure)
			if !ok || hint.OwnerHost != owner || hint.CurrentHost != peerAddress {
				return status.Error(codes.InvalidArgument, "wrong ownership hint")
			}
		}
		route.trace = append(route.trace, address+"/"+status.Code(err).String())
		return err
	}
	options := []grpc.DialOption{grpc.WithDisableRetry(), grpc.WithChainUnaryInterceptor(observe)}
	if address == owner {
		options = append(options, grpc.WithStatsHandler(importSent{route.sent}))
	}
	conn, err := rpc.Dial("passthrough:///"+address, nil, log.NewNoopLogger(), metrics.NoopMetricsHandler, options...)
	if err != nil {
		panic(err)
	}
	return conn
}

func (route *importRoute) verify(t *testing.T, caller int, result codes.Code) {
	t.Helper()
	trace := route.trace
	t.Logf("automatic caller=%d wire=%v", caller, trace)
	if len(trace) < 3 || trace[0] != "127.0.0.1:7334/Aborted" || trace[1] != "127.0.0.1:7234/Unavailable" || trace[len(trace)-1] != "127.0.0.1:7334/"+result.String() {
		t.Fatal("missing automatic redirect, interruption or recovery")
	}
}

// Hold client delivery until both transports have emitted their payload.
type commitReplayGate struct {
	importSent
	sent    chan string
	release chan struct{}
}

func (g *commitReplayGate) HandleRPC(ctx context.Context, event stats.RPCStats) {
	out, ok := event.(*stats.OutPayload)
	if !ok {
		return
	}
	var path string
	switch out.Payload.(type) {
	case *historyservice.ImportWorkflowExecutionRequest:
		path = "history"
	case *adminservice.ImportWorkflowExecutionRequest:
		path = "frontend"
	default:
		return
	}
	select {
	case g.sent <- path:
	case <-ctx.Done():
		return
	}
	select {
	case <-g.release:
	case <-ctx.Done():
	}
}

type importSent struct{ sent chan struct{} }

func (s importSent) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (s importSent) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (s importSent) HandleConn(context.Context, stats.ConnStats) {}
func (s importSent) HandleRPC(_ context.Context, event stats.RPCStats) {
	if _, ok := event.(*stats.OutPayload); ok {
		select {
		case s.sent <- struct{}{}:
		default:
		}
	}
}
