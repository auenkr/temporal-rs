package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestHistoryImport(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "history_import" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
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
	_, err = service.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: source, Reason: "import"})
	check(err)
	connect := func(side string) historyservice.HistoryServiceClient {
		conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			var remote peer.Peer
			err := invoke(ctx, method, req, reply, cc, append(opts, grpc.Peer(&remote))...)
			if remote.Addr == nil || remote.Addr.String() != "127.0.0.1:7234" {
				return fmt.Errorf("wrong peer %v: %w", remote.Addr, err)
			}
			t.Log(side, servers.PIDs()["history"], remote.Addr, method, status.Code(err), status.Convert(err).Message())
			return err
		}))
		check(err)
		t.Cleanup(func() { conn.Close() })
		return historyservice.NewHistoryServiceClient(conn)
	}
	host := connect(first)
	read := func(execution *commonpb.WorkflowExecution) *adminservice.GetWorkflowExecutionRawHistoryResponse {
		result, err := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: execution, StartEventId: 1, MaximumPageSize: 100}})
		check(err)
		return result.Response
	}
	raw := read(source)
	if len(raw.HistoryBatches) != 2 {
		t.Fatalf("unexpected source: %v", raw)
	}
	target := &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()}
	request := &historyservice.ImportWorkflowExecutionRequest{NamespaceId: ns, Execution: target, VersionHistory: raw.VersionHistory}
	if _, err := host.ImportWorkflowExecution(ctx, request); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "ImportWorkflowExecution cannot import empty history events" {
		t.Fatalf("empty import: %v", err)
	}
	verify := func(want string) {
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", "history_import", "-v", "rid="+target.RunId)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT (SELECT count(*) FROM executions WHERE run_id=uuid_send(:'rid'::uuid)),(SELECT count(*) FROM history_node WHERE tree_id=uuid_send(:'rid'::uuid));`)
		output, err := cmd.CombinedOutput()
		check(err)
		if strings.TrimSpace(string(output)) != want {
			t.Fatalf("execution|nodes: want %s got %s", want, output)
		}
	}
	for index, batch := range raw.HistoryBatches {
		if index == 1 {
			check(servers.SwapHistory(ctx, second))
			host = connect(second)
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
}
