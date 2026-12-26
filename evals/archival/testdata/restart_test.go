package main

import (
	"context"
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
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	archiverpb "go.temporal.io/server/api/archiver/v1"
	"go.temporal.io/server/common/codec"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestArchiveRestart(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "archive_restart" || os.Getenv("SQL_HOST") != "127.0.0.1" {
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
	wait := func(label string, condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(100 * time.Second)
		for !condition() {
			if ctx.Err() != nil || time.Now().After(deadline) {
				t.Fatal("timeout: " + label)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	sql := func(statement string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", "archive_restart", "-c", statement)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("psql: %v: %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	first, second := os.Getenv("FIRST"), os.Getenv("SECOND")
	blocked := first == cluster.Rust && second == cluster.Rust
	environment, err := serverEnvironment()
	check(err)
	impl := map[string]string{"matching": cluster.Go, "worker": cluster.Go, "frontend": cluster.Go, "history": first}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: environment, LogDir: os.Getenv("RESULTS")})
	check(err)
	defer servers.Kill()
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	service := wf.NewWorkflowServiceClient(conn)
	dir := t.TempDir()
	visibility := filepath.Join(t.TempDir(), "visibility")
	ns := "archive-" + uuid.NewString()
	register := &wf.RegisterNamespaceRequest{
		Namespace:                        ns,
		WorkflowExecutionRetentionPeriod: durationpb.New(12 * time.Second),
		HistoryArchivalState:             enumspb.ARCHIVAL_STATE_ENABLED,
		HistoryArchivalUri:               "file://" + dir,
	}
	register.VisibilityArchivalState = enumspb.ARCHIVAL_STATE_ENABLED
	register.VisibilityArchivalUri = "file://" + visibility
	_, err = service.RegisterNamespace(ctx, register)
	check(err)
	if blocked {
		check(os.WriteFile(visibility, []byte("blocked"), 0600))
	}
	id := uuid.NewString()
	execution := &commonpb.WorkflowExecution{WorkflowId: id}
	wait("start", func() bool {
		resp, err := service.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: id, RequestId: id,
			WorkflowType: &commonpb.WorkflowType{Name: "archive"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "archive", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Memo:         &commonpb.Memo{Fields: map[string]*commonpb.Payload{"fixture": {Data: []byte("restart")}}},
		})
		if err != nil {
			t.Log(err)
			return false
		}
		execution.RunId = resp.RunId
		return true
	})
	run := uuid.MustParse(execution.RunId).String()
	sql(fmt.Sprintf(`CREATE SEQUENCE attempts;
CREATE TABLE gate (blocked boolean);
INSERT INTO gate VALUES (true);
CREATE FUNCTION reject_retention() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF position(convert_to('%s','UTF8') in NEW.data)>0 THEN
   PERFORM nextval('attempts');
   IF (SELECT blocked FROM gate) THEN RAISE EXCEPTION 'archive restart barrier'; END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER archive_barrier BEFORE INSERT ON timer_tasks FOR EACH ROW EXECUTE FUNCTION reject_retention();`, run))
	_, err = service.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, Reason: "restart"})
	check(err)
	read := func(skip bool) (*historypb.History, bool, error) {
		req := &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution, MaximumPageSize: 1, SkipArchival: skip}
		history := &historypb.History{}
		for page := 0; page < 10; page++ {
			resp, err := service.GetWorkflowExecutionHistory(ctx, req)
			if err != nil {
				return nil, false, err
			}
			history.Events = append(history.Events, resp.GetHistory().GetEvents()...)
			if len(resp.NextPageToken) == 0 {
				return history, resp.Archived, nil
			}
			req.NextPageToken = resp.NextPageToken
		}
		return nil, false, fmt.Errorf("pagination did not terminate")
	}
	live, archived, err := read(true)
	check(err)
	if archived || len(live.Events) < 3 || live.Events[len(live.Events)-1].EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED {
		t.Fatal("missing closed live history")
	}
	verifyFile := func() bool {
		files, err := filepath.Glob(filepath.Join(dir, "*.history"))
		check(err)
		if len(files) != 1 {
			return false
		}
		data, err := os.ReadFile(files[0])
		if err != nil {
			return false
		}
		encoder := codec.NewJSONPBEncoder()
		batches, err := encoder.DecodeHistories(data)
		if err != nil {
			return false
		}
		actual := &historypb.History{}
		for _, batch := range batches {
			actual.Events = append(actual.Events, batch.Events...)
		}
		return proto.Equal(live, actual)
	}
	attempted := func() bool { return sql("SELECT is_called FROM attempts") == "t" }
	wait("archive published", verifyFile)
	if !blocked {
		wait("rejected retention transaction", attempted)
	}
	check(servers.CrashService("history"))
	files, err := filepath.Glob(filepath.Join(dir, "*.history"))
	check(err)
	if len(files) != 1 || !verifyFile() {
		t.Fatal("archive missing at crash boundary")
	}
	marker := time.Unix(1000, 0)
	check(os.Chtimes(files[0], marker, marker))
	readRecord := func() (string, *archiverpb.VisibilityRecord) {
		paths, err := filepath.Glob(filepath.Join(visibility, "*", "*.visibility"))
		check(err)
		if len(paths) != 1 {
			t.Fatalf("expected one visibility record, found %v", paths)
		}
		data, err := os.ReadFile(paths[0])
		check(err)
		record := &archiverpb.VisibilityRecord{}
		check(protojson.Unmarshal(data, record))
		if record.RunId != run || record.WorkflowId != id || record.Namespace != ns ||
			record.HistoryArchivalUri != register.HistoryArchivalUri || record.HistoryLength != int64(len(live.Events)) ||
			record.Status != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED || string(record.GetMemo().GetFields()["fixture"].GetData()) != "restart" {
			t.Fatalf("incorrect visibility record: %v", record)
		}
		return paths[0], record
	}
	var before *archiverpb.VisibilityRecord
	if !blocked {
		var path string
		path, before = readRecord()
		check(os.Chtimes(path, marker, marker))
	}
	if sql(fmt.Sprintf("SELECT count(*) FROM executions WHERE run_id=uuid_send('%s'::uuid)", run)) != "1" {
		t.Fatal("run deleted before handoff")
	}
	t.Logf("killed %s after archive, run=%s; restarting %s", first, run, second)
	sql("UPDATE gate SET blocked=false")
	impl["history"] = second
	check(servers.StartService(ctx, "history"))
	if blocked {
		time.Sleep(20 * time.Second)
		after, archived, err := read(true)
		check(err)
		if attempted() || archived || !proto.Equal(live, after) || !verifyFile() {
			t.Fatal("required visibility target did not guard retention")
		}
		check(os.Remove(visibility))
	}
	wait("live retention", func() bool {
		_, _, err := read(true)
		return status.Code(err) == codes.NotFound
	})
	if !verifyFile() {
		t.Fatal("retry changed archived history")
	}
	path, after := readRecord()
	visibilityInfo, err := os.Stat(path)
	check(err)
	if !visibilityInfo.ModTime().After(marker) || (before != nil && !proto.Equal(before, after)) {
		t.Fatalf("visibility replay mismatch: before=%v after=%v", before, after)
	}
	info, err := os.Stat(files[0])
	check(err)
	if !info.ModTime().After(marker) {
		t.Fatal("replacement History did not rewrite the archive")
	}
	var goPage *wf.ListArchivedWorkflowExecutionsResponse
	for _, frontend := range []string{cluster.Go, cluster.Rust} {
		if frontend == cluster.Rust {
			check(servers.SwapNamespaceFrontend(ctx, frontend))
		}
		wait(frontend+" archived read", func() bool {
			after, archived, err := read(false)
			if err != nil {
				t.Log(err)
			}
			return err == nil && archived && proto.Equal(live, after)
		})
		t.Logf("%s frontend read %d archived events", frontend, len(live.Events))
		query := &wf.ListArchivedWorkflowExecutionsRequest{
			Namespace: ns, PageSize: 1,
			Query: fmt.Sprintf("WorkflowId = '%s' AND (ExecutionStatus = 'Terminated' AND RunId = '%s')", id, run),
		}
		page, err := service.ListArchivedWorkflowExecutions(ctx, query)
		check(err)
		if len(page.Executions) != 1 || page.Executions[0].GetExecution().GetRunId() != run || len(page.NextPageToken) == 0 {
			t.Fatalf("%s visibility page: %v", frontend, page)
		}
		if goPage == nil {
			goPage = page
		} else if !proto.Equal(goPage, page) {
			t.Fatalf("visibility pages differ: Go=%v Rust=%v", goPage, page)
		}
		query.NextPageToken = goPage.NextPageToken
		last, err := service.ListArchivedWorkflowExecutions(ctx, query)
		check(err)
		if len(last.Executions) != 0 || len(last.NextPageToken) != 0 {
			t.Fatalf("unexpected final visibility page: %v", last)
		}
		query.NextPageToken = nil
		query.Query = "ExecutionStatus = 'Completed'"
		empty, err := service.ListArchivedWorkflowExecutions(ctx, query)
		check(err)
		if len(empty.Executions) != 0 || len(empty.NextPageToken) != 0 {
			t.Fatalf("unexpected filtered execution: %v", empty)
		}
		query.Query = "ExecutionStatus = 'Running'"
		if _, err := service.ListArchivedWorkflowExecutions(ctx, query); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s invalid filter: %v", frontend, err)
		}
	}
}
