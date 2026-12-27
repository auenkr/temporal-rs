package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestFirstReverseRead(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "reverse_first_read" || os.Getenv("SQL_HOST") != "127.0.0.1" {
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
	env, err := serverEnvironment()
	check(err)
	logs := os.Getenv("RESULTS")
	check(os.MkdirAll(filepath.Join(logs, "namespace-logs"), 0700))
	config, err := filepath.Abs("../../../rust/crates/temporal-config/src/config_template_embedded.yaml")
	check(err)
	env = append(env, "GRPC_GO_LOG_SEVERITY_LEVEL=info", "GRPC_GO_LOG_VERBOSITY_LEVEL=2")
	env = append(env, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+config)
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	impl := map[string]string{"matching": cluster.Go, "worker": cluster.Go, "frontend": cluster.Go, "history": first}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: env, LogDir: logs})
	check(err)
	defer servers.Kill()
	const rustAddress = "127.0.0.1:9233"
	extra := &restoreCluster{name: "active", config: config, env: append(env[:len(env):len(env)],
		"FRONTEND_GRPC_PORT=9233", "FRONTEND_MEMBERSHIP_PORT=9933", "FRONTEND_HTTP_PORT=9243")}
	process, err := extra.launch(ctx, binaries[cluster.Rust], "first-read", "frontend")
	check(err)
	defer func() { check(stopRestoreServer(process)) }()
	check(servers.ExpectSecondFrontend(ctx, rustAddress))
	addresses := []string{cluster.FrontendAddress, rustAddress}
	clients := make([]wf.WorkflowServiceClient, 2)
	for i, address := range addresses {
		conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		check(err)
		defer conn.Close()
		clients[i] = wf.NewWorkflowServiceClient(conn)
	}
	name, id := "first-"+uuid.NewString(), uuid.NewString()
	_, err = clients[0].RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	check(err)
	start, err := clients[0].StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{Namespace: name, WorkflowId: id, WorkflowType: &commonpb.WorkflowType{Name: "first"}, TaskQueue: &taskqueuepb.TaskQueue{Name: id}, RequestId: id})
	check(err)
	_, err = clients[0].TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: start.RunId}, Reason: "first-read"})
	check(err)
	request := &wf.GetWorkflowExecutionHistoryReverseRequest{Namespace: name, Execution: &commonpb.WorkflowExecution{WorkflowId: id}, MaximumPageSize: 1}
	initial, err := clients[0].GetWorkflowExecutionHistoryReverse(ctx, request)
	check(err)
	if len(initial.NextPageToken) == 0 || len(initial.History.Events) != 1 || initial.History.Events[0].EventId != 3 {
		t.Fatalf("unexpected initial page %v", initial)
	}
	request.NextPageToken = initial.NextPageToken
	want, err := clients[0].GetWorkflowExecutionHistoryReverse(ctx, request)
	check(err)
	if len(want.NextPageToken) != 0 || len(want.History.Events) != 2 || want.History.Events[0].EventId != 2 || want.History.Events[1].EventId != 1 {
		t.Fatalf("unexpected suffix %v", want)
	}
	for i, client := range clients {
		check(awaitRestore(ctx, "warm "+addresses[i], func(ctx context.Context) error {
			page, err := client.GetWorkflowExecutionHistoryReverse(ctx, request)
			if err == nil && !proto.Equal(page, want) {
				return fmt.Errorf("incorrect warm page %v", page)
			}
			return err
		}))
	}
	file, err := os.Create(filepath.Join(logs, "first-read.jsonl"))
	check(err)
	defer file.Close()
	type sample struct {
		Round, Attempt, PID int
		From, To, Frontend  string
		Code, Message       string
		StartUS, EndUS      int64
		Exact               bool
		ReadyUTC            string
	}
	from := first
	for round, to := range []string{second, first, second} {
		pids := []int{servers.PIDs()["frontend"], process.Process.Pid}
		for i, pid := range pids {
			actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
			check(err)
			expected, err := os.Stat(binaries[[]string{cluster.Go, cluster.Rust}[i]])
			check(err)
			if !os.SameFile(actual, expected) {
				t.Fatalf("wrong Frontend binary at %d", pid)
			}
		}
		check(servers.ObserveHistoryReady(ctx, to, func(ready time.Time) {
			results := make(chan sample, 2)
			read := func(i, attempt int) {
				call, done := context.WithTimeout(ctx, 5*time.Second)
				defer done()
				var remote peer.Peer
				begin := time.Since(ready)
				page, err := clients[i].GetWorkflowExecutionHistoryReverse(call, request, grpc.Peer(&remote))
				end := time.Since(ready)
				s := sample{ReadyUTC: ready.UTC().Format(time.RFC3339Nano), Round: round + 1, Attempt: attempt, PID: pids[i], From: from, To: to, Frontend: addresses[i], Code: status.Code(err).String(), Message: status.Convert(err).Message(), StartUS: begin.Microseconds(), EndUS: end.Microseconds(), Exact: proto.Equal(page, want)}
				if remote.Addr == nil || remote.Addr.String() != addresses[i] {
					s.Code = "WrongPeer"
				}
				results <- s
			}
			for i := range clients {
				go read(i, 1)
			}
			for pending := 2; pending > 0; {
				s := <-results
				check(json.NewEncoder(file).Encode(s))
				t.Logf("sample %+v", s)
				if s.Code == "Unavailable" && time.Since(ready) < 20*time.Second {
					i := 0
					if s.Frontend == rustAddress {
						i = 1
					}
					time.AfterFunc(100*time.Millisecond, func() { read(i, s.Attempt+1) })
					continue
				}
				if s.Code != "OK" || !s.Exact {
					t.Errorf("unrecovered or incorrect response %+v", s)
				}
				pending--
			}
		}))
		t.Logf("round %d converged, History pid=%d", round+1, servers.PIDs()["history"])
		from = to
	}
}
