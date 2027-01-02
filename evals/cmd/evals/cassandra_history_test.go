package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cmd "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	hist "go.temporal.io/api/history/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// cassandraCluster has the configuration of a cluster with its stores in the
// keyspace CASSANDRA_KEYSPACE, or in PostgreSQL's DBNAME if MAIN_STORE says so.
// It does not start servers.
func cassandraCluster(t *testing.T) *restoreCluster {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(os.Chdir("../.."))
	c := &restoreCluster{name: "active", address: "127.0.0.1:7233", config: filepath.Join(os.Getenv("RESULTS"), "active.yaml")}
	template, err := os.ReadFile("../rust/crates/temporal-config/src/config_template_embedded.yaml")
	check(err)
	prefix, sql, ok := strings.Cut(string(template), `{{- else if eq $db "postgres12" "postgres12_pgx" }}`)
	_, visibility, found := strings.Cut(sql, "        visibility:")
	if !ok || !found {
		t.Fatal("missing postgres template")
	}
	config := string(template)
	if os.Getenv("MAIN_STORE") != "postgres" {
		config = prefix + `{{- else if eq $db "postgres12" "postgres12_pgx" }}
        default:
            cassandra:
                hosts: 127.0.0.1
                port: 9042
                keyspace: ` + getenv("CASSANDRA_KEYSPACE", "global_active") + `
        visibility:` + visibility
	}
	check(os.WriteFile(c.config, []byte(config), 0600))
	c.env, err = serverEnvironment()
	check(err)
	c.env = append(c.env, "VISIBILITY_DBNAME="+getenv("CASSANDRA_VISIBILITY", "visibility_active"), "GOMAXPROCS=2")
	c.conn, err = grpc.NewClient(c.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	c.workflow = wf.NewWorkflowServiceClient(c.conn)
	return c
}

func TestCassandraHistoryCertification(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("CASSANDRA_CERT") != "isolated" {
		t.Skip("requires disposable Actions services")
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Minute)
	defer cancel()
	c := cassandraCluster(t)
	defer func() {
		if err := c.close(); err != nil {
			t.Error(err)
		}
	}()
	goBin, rust := os.Getenv("GO_SERVER"), os.Getenv("RUST_SERVER")
	launch := func(binary, label, role string) *exec.Cmd {
		p, err := c.launch(ctx, binary, label, role)
		check(err)
		t.Log(label, p.Process.Pid)
		return p
	}
	c.frontend = launch(goBin, "go", "frontend")
	check(c.ready(ctx))
	c.peers = append(c.peers, launch(rust, "matching", "matching"))
	c.peers = append(c.peers, launch(rust, "history-first", "history"))
	const ns = "cass-cert"
	_, err := c.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	check(err)
	q := &queue.TaskQueue{Name: "cert"}
	start := &wf.StartWorkflowExecutionRequest{Namespace: ns, WorkflowId: "handoff", WorkflowType: &common.WorkflowType{Name: "cert"}, TaskQueue: q, RequestId: "8c4e8fa1-61b7-4078-b8e8-840ce006af01", WorkflowTaskTimeout: durationpb.New(4 * time.Minute)}
	var run *wf.StartWorkflowExecutionResponse
	check(awaitRestore(ctx, "Rust History started workflow", func(ctx context.Context) error {
		run, err = c.workflow.StartWorkflowExecution(ctx, start)
		return err
	}))
	ex := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: run.RunId}
	// A readable History shard does not imply the replacement Frontend
	// has discovered Matching. Check routing without consuming a task.
	waitMatching := func() {
		check(awaitRestoreFor(ctx, 30*time.Second, "Matching route ready", func(ctx context.Context) error {
			_, err := c.workflow.DescribeTaskQueue(ctx, &wf.DescribeTaskQueueRequest{
				Namespace: ns, TaskQueue: q, TaskQueueType: enum.TASK_QUEUE_TYPE_WORKFLOW,
			})
			if err != nil {
				t.Log("waiting for Matching route", err)
			}
			return err
		}))
	}
	poll := func() []byte {
		task, err := c.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: q, Identity: "cert"})
		check(err)
		if len(task.TaskToken) == 0 || !proto.Equal(task.WorkflowExecution, ex) {
			t.Fatal("wrong task", task)
		}
		return task.TaskToken
	}
	history := func(count int) *hist.History {
		t.Helper()
		var result *wf.GetWorkflowExecutionHistoryResponse
		check(awaitRestore(ctx, "history readable", func(ctx context.Context) error {
			result, err = c.workflow.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: ex})
			return err
		}))
		if len(result.NextPageToken) != 0 || len(result.History.Events) != count {
			t.Fatal(result)
		}
		for i, e := range result.History.Events {
			if e.EventId != int64(i+1) {
				t.Fatal(e)
			}
		}
		return result.History
	}
	token := poll()
	before := history(3)
	t.Log("Rust History and Matching issued first task")
	live := os.Getenv("HISTORY_LIVE_RF3") == "true"
	resume := &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: ex, SignalName: "resume", RequestId: "8c4e8fa1-61b7-4078-b8e8-840ce006af02"}
	finish := &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: ex, SignalName: "finish", RequestId: "8c4e8fa1-61b7-4078-b8e8-840ce006af03"}
	cut := func(signal *wf.SignalWorkflowExecutionRequest) func() {
		if live {
			return cassandraLiveCut(t, ctx, c, signal)
		}
		check(stopRestoreServer(c.peers[1]))
		c.peers[1] = nil
		return func() {}
	}
	replay := cut(resume)
	if !live && os.Getenv("HISTORY_RF3") == "true" {
		// Keep the original task token and history across a real loss of two
		// replicas. The old History has exited and no replacement is polling.
		for _, phase := range []string{"outage", "restore"} {
			ring := exec.CommandContext(ctx, "bash", "matching/testdata/cassandra/ring.sh", phase)
			ring.Stdout, ring.Stderr = os.Stdout, os.Stderr
			check(ring.Run())
		}
	}
	if os.Getenv("HISTORY_RF3") == "true" {
		cassandraHeartbeats(t, ctx)
	}
	c.peers[1] = launch(goBin, "history-go", "history")
	check(c.swap(ctx, rust, "frontend-rust"))
	replay()
	if !proto.Equal(before, history(3)) {
		t.Fatal("Rust to Go history changed")
	}
	waitMatching()
	_, err = c.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: token, Identity: "cert"})
	check(err)
	if !live {
		_, err = c.workflow.SignalWorkflowExecution(ctx, resume)
		check(err)
	}
	token = poll()
	before = history(7)
	replay = cut(finish)
	if live {
		cassandraHeartbeats(t, ctx)
	}
	check(stopRestoreServer(c.peers[0]))
	c.peers[0] = nil
	c.peers[0] = launch(goBin, "matching-go", "matching")
	c.peers[1] = launch(rust, "history-return", "history")
	replay()
	if !proto.Equal(before, history(7)) {
		t.Fatal("Go to Rust history changed")
	}
	waitMatching()
	_, err = c.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: token, Identity: "cert"})
	check(err)
	if !live {
		_, err = c.workflow.SignalWorkflowExecution(ctx, finish)
		check(err)
	}
	token = poll()
	t.Log("returned Rust History dispatched through Go Matching")
	payload := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("done")}}}
	_, err = c.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: token, Identity: "cert", Commands: []*cmd.Command{{CommandType: enum.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &cmd.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &cmd.CompleteWorkflowExecutionCommandAttributes{Result: payload}}}}})
	check(err)
	closed := history(13)
	want := []enum.EventType{enum.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED}
	for i := 0; i < 3; i++ {
		if i > 0 {
			want = append(want, enum.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
		}
		want = append(want, enum.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enum.EVENT_TYPE_WORKFLOW_TASK_STARTED, enum.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
	}
	want = append(want, enum.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
	for i, event := range closed.Events {
		if event.EventType != want[i] {
			t.Fatal(event, want[i])
		}
	}
	for i, expected := range []*wf.SignalWorkflowExecutionRequest{resume, finish} {
		got := closed.Events[4+i*4].GetWorkflowExecutionSignaledEventAttributes()
		if got.GetSignalName() != expected.SignalName {
			t.Fatal("incorrect signal", got)
		}
	}
	if !proto.Equal(payload, closed.Events[12].GetWorkflowExecutionCompletedEventAttributes().GetResult()) {
		t.Fatal("wrong completion payload")
	}
	check(c.swap(ctx, goBin, "frontend-return"))
	if !proto.Equal(closed, history(13)) {
		t.Fatal("closed history changed")
	}
}
