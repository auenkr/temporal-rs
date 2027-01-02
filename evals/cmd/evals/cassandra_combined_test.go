package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	ms "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const workerMember = 6939

var memberPorts = map[string]int{"frontend": frontendMember, "history": historyMember, "matching": matchingMember, "worker": workerMember}

// Each process of a deployment is "version:service+service".
var cassandraDeployments = map[string][]string{
	"go-combined":   {"go:frontend+history+matching"},
	"rust-combined": {"rust:frontend+history+matching"},
	"go-separate":   {"go:matching", "go:history", "go:frontend"},
	"go-frontend":   {"rust:history+matching", "go:frontend"},
	"rust-frontend": {"go:history+matching", "rust:frontend"},
}

type cassandraCombined struct {
	cassandraRestart
	launches int
}

func startCombined(t *testing.T, ctx context.Context) *cassandraCombined {
	t.Helper()
	r := &cassandraCombined{cassandraRestart: cassandraRestart{t: t, ctx: ctx, c: cassandraCluster(t)}}
	// Otherwise this client waits ever longer before it connects again.
	require.NoError(t, r.c.conn.Close())
	var err error
	r.c.conn, err = grpc.NewClient(r.c.address, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: 200 * time.Millisecond, Multiplier: 1.5, MaxDelay: time.Second}, MinConnectTimeout: time.Second}))
	require.NoError(t, err)
	r.c.workflow = wf.NewWorkflowServiceClient(r.c.conn)
	t.Cleanup(func() {
		if err := r.c.close(); err != nil {
			t.Error(err)
		}
	})
	if os.Getenv("MAIN_STORE") == "postgres" {
		r.pg, err = pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/"+os.Getenv("DBNAME")+"?sslmode=disable")
		require.NoError(t, err)
		t.Cleanup(func() { _ = r.pg.Close(context.Background()) })
		return r
	}
	cluster := gocql.NewCluster("127.0.0.1")
	cluster.Keyspace = getenv("CASSANDRA_KEYSPACE", "global_active")
	cluster.NumConns = 1
	cluster.Timeout = 2 * time.Second
	r.db, err = cluster.CreateSession()
	require.NoError(t, err)
	t.Cleanup(r.db.Close)
	return r
}

// heard waits until all services have written a heartbeat after since.
func (r *cassandraCombined) heard(since time.Time, services ...string) {
	r.t.Helper()
	require.NoError(r.t, awaitRestore(r.ctx, fmt.Sprintf("%v heard of", services), func(context.Context) error {
		latest, err := r.heartbeats(gocql.LocalQuorum)
		for _, service := range services {
			if at := latest[memberPorts[service]]; err == nil && !at.After(since) {
				err = fmt.Errorf("%s was last heard of at %v", service, at)
			}
		}
		return err
	}))
}

// launch starts a process and returns the hosts that each of its services
// found in cluster_membership.
func (r *cassandraCombined) launch(process string) (*exec.Cmd, []string) {
	r.t.Helper()
	version, names, ok := strings.Cut(process, ":")
	require.True(r.t, ok, process)
	services := strings.Split(names, "+")
	binary := map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}[version]
	switch process {
	case "go:worker":
		binary = getenv("GO_WORKER", binary)
	case "rust:worker":
		// Ordinary builds have no Worker.
		binary = os.Getenv("RUST_WORKER")
	}
	require.NotEmpty(r.t, binary)
	r.launches++
	label := fmt.Sprintf("%02d-%s-%s", r.launches, version, names)
	since := time.Now()
	cmd, err := r.c.launch(r.ctx, binary, label, services...)
	require.NoError(r.t, err)
	r.c.peers = append(r.c.peers, cmd)
	r.t.Logf("started %s, process %d", label, cmd.Process.Pid)
	r.heard(since, services...)
	path := filepath.Join(os.Getenv("RESULTS"), "namespace-logs", r.c.name+"-"+label+".log")
	var found []string
	require.NoError(r.t, awaitRestore(r.ctx, label+" looked for hosts", func(context.Context) error {
		out, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		found = nil
		for line := range strings.Lines(string(out)) {
			if strings.Contains(line, "bootstrap hosts fetched") {
				found = append(found, strings.TrimSpace(line))
			}
		}
		if len(found) < len(services) {
			return fmt.Errorf("%d of %d services did", len(found), len(services))
		}
		return nil
	}))
	return cmd, found
}

func (r *cassandraCombined) stop(cmd *exec.Cmd) {
	r.t.Helper()
	r.c.peers = slices.DeleteFunc(r.c.peers, func(p *exec.Cmd) bool { return p == cmd })
	require.NoError(r.t, stopRestoreServer(cmd))
}

// deploy replaces all servers, and returns how long it took until a workflow
// started and completed. Only such requests count as ready.
func (r *cassandraCombined) deploy(name string) time.Duration {
	r.t.Helper()
	require.Contains(r.t, cassandraDeployments, name)
	for len(r.c.peers) > 0 {
		r.stop(r.c.peers[len(r.c.peers)-1])
	}
	since := time.Now()
	for _, process := range cassandraDeployments[name] {
		r.launch(process)
	}
	if r.starts == 0 {
		require.NoError(r.t, r.c.ready(r.ctx))
		for _, namespace := range []string{"restart", "startup", "doomed"} {
			_, err := r.c.workflow.RegisterNamespace(r.ctx, &wf.RegisterNamespaceRequest{Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
			require.NoError(r.t, err)
		}
	}
	return r.served(since)
}

// served waits until a workflow starts, and completes it and those that were
// left open.
func (r *cassandraCombined) served(since time.Time, open ...string) time.Duration {
	r.t.Helper()
	var last string
	for {
		id, err := r.start()
		if err == nil {
			open = append(open, id)
			break
		}
		if err.Error() != last {
			last = err.Error()
			r.t.Logf("after %v: %v", time.Since(since), err)
		}
		require.Less(r.t, time.Since(since), 2*time.Minute, last)
		time.Sleep(200 * time.Millisecond)
	}
	left := slices.Clone(open)
	require.NoError(r.t, awaitRestore(r.ctx, fmt.Sprintf("%v completed", open), func(attempt context.Context) error {
		task, err := r.c.workflow.PollWorkflowTaskQueue(attempt, &wf.PollWorkflowTaskQueueRequest{Namespace: "restart", TaskQueue: &taskqueuepb.TaskQueue{Name: "restart"}, Identity: "restart"})
		if err == nil && len(task.TaskToken) > 0 {
			err = r.complete(attempt, task)
		}
		if err != nil {
			return err
		}
		left = slices.DeleteFunc(left, func(id string) bool { return id == task.GetWorkflowExecution().GetWorkflowId() })
		if len(left) > 0 {
			return fmt.Errorf("still open: %v", left)
		}
		return nil
	}))
	took := time.Since(since)
	for _, id := range open {
		info, err := r.c.workflow.DescribeWorkflowExecution(r.ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: "restart", Execution: &commonpb.WorkflowExecution{WorkflowId: id}})
		require.NoError(r.t, err)
		require.Equal(r.t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, info.GetWorkflowExecutionInfo().GetStatus(), id)
	}
	return took
}

func (r *cassandraCombined) complete(ctx context.Context, task *wf.PollWorkflowTaskQueueResponse) error {
	_, err := r.c.workflow.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: "restart", TaskToken: task.TaskToken, Identity: "restart",
		Commands: []*commandpb.Command{{CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{}}}}})
	return err
}

// repeatedTasks gives Matching the same workflow task three times, as when the
// reply to the first attempts is lost. Only one of them may start.
func (r *cassandraCombined) repeatedTasks(name string) {
	r.t.Helper()
	namespace, err := r.c.workflow.DescribeNamespace(r.ctx, &wf.DescribeNamespaceRequest{Namespace: "restart"})
	require.NoError(r.t, err)
	queue := &taskqueuepb.TaskQueue{Name: name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	started, err := r.c.workflow.StartWorkflowExecution(r.ctx, &wf.StartWorkflowExecutionRequest{Namespace: "restart", WorkflowId: name, RequestId: uuid.NewString(),
		WorkflowType: &commonpb.WorkflowType{Name: "restart"}, TaskQueue: queue})
	require.NoError(r.t, err)
	execution := &commonpb.WorkflowExecution{WorkflowId: name, RunId: started.RunId}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(r.t, err)
	defer conn.Close()
	for range 2 {
		attempt, cancel := context.WithTimeout(r.ctx, 10*time.Second)
		_, err = ms.NewMatchingServiceClient(conn).AddWorkflowTask(attempt, &ms.AddWorkflowTaskRequest{NamespaceId: namespace.GetNamespaceInfo().GetId(), Execution: execution, TaskQueue: queue,
			ScheduledEventId: 2, ScheduleToStartTimeout: durationpb.New(time.Minute)})
		cancel()
		require.NoError(r.t, err)
	}
	var tasks []*wf.PollWorkflowTaskQueueResponse
	for empty := 0; empty < 2; {
		attempt, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		task, err := r.c.workflow.PollWorkflowTaskQueue(attempt, &wf.PollWorkflowTaskQueueRequest{Namespace: "restart", TaskQueue: queue, Identity: "restart"})
		cancel()
		if status.Code(err) != codes.DeadlineExceeded {
			require.NoError(r.t, err)
		}
		if len(task.GetTaskToken()) == 0 {
			empty++
			continue
		}
		tasks = append(tasks, task)
	}
	require.Len(r.t, tasks, 1, "a repeated task was started again")
	require.NoError(r.t, r.complete(r.ctx, tasks[0]))
	history, err := r.c.workflow.GetWorkflowExecutionHistory(r.ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: "restart", Execution: execution})
	require.NoError(r.t, err)
	var events []string
	for _, event := range history.GetHistory().GetEvents() {
		events = append(events, event.GetEventType().String())
	}
	require.Equal(r.t, []string{"WorkflowExecutionStarted", "WorkflowTaskScheduled", "WorkflowTaskStarted", "WorkflowTaskCompleted", "WorkflowExecutionCompleted"}, events)
}

// startupWorker runs the workflows of startupScenario. Its activity reports
// when it starts, and then waits for its release.
func (r *cassandraCombined) startupWorker() (client.Client, chan string, chan struct{}) {
	r.t.Helper()
	started, release := make(chan string, 4), make(chan struct{})
	sdk, err := client.NewLazyClient(client.Options{HostPort: r.c.address, Namespace: "startup"})
	require.NoError(r.t, err)
	r.t.Cleanup(sdk.Close)
	w := worker.New(sdk, startupQueue, worker.Options{})
	w.RegisterWorkflow(startupParent)
	w.RegisterWorkflow(startupChild)
	w.RegisterWorkflow(startupTarget)
	w.RegisterActivity(startupFlaky)
	w.RegisterActivityWithOptions(func(ctx context.Context) error {
		started <- activity.GetInfo(ctx).WorkflowExecution.ID
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, activity.RegisterOptions{Name: "held"})
	require.NoError(r.t, awaitRestore(r.ctx, "SDK worker started", func(context.Context) error { return w.Start() }))
	r.t.Cleanup(w.Stop)
	return sdk, started, release
}

func summarize(t *testing.T, header, row string) {
	t.Helper()
	t.Log(row)
	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		columns := strings.Count(header, "|") - 1
		require.NoError(t, os.WriteFile(path, []byte(header+"\n|"+strings.Repeat(" --- |", columns)+"\n"+row+"\n"), 0600))
	}
}

// Two deployments follow one another on the same database, each with several
// services in a process. Workflows that are open during the exchanges must
// leave the same events as with Go alone.
func TestCassandraCombined(t *testing.T) {
	first, second, ok := strings.Cut(os.Getenv("DEPLOYMENTS"), " ")
	if os.Getenv("GITHUB_ACTIONS") != "true" || !ok {
		t.Skip("requires disposable Actions services")
	}
	// The context of the test ends before its servers are stopped.
	ctx, cancel := context.WithTimeout(context.Background(), 22*time.Minute)
	t.Cleanup(cancel)
	r := startCombined(t, ctx)
	took := map[string][]string{}
	deploy := func(name string) {
		t.Helper()
		after := r.deploy(name)
		t.Logf("%s completed a workflow after %v", name, after)
		took[name] = append(took[name], fmt.Sprintf("%.1f s", after.Seconds()))
	}
	// This also creates the cluster row and the system namespace.
	deploy(first)

	sdk, started, release := r.startupWorker()
	r.repeatedTasks("repeated-first")
	events := startupScenario(t, ctx, r.c, sdk, "exchange", nil, started, release, func(stage string) {
		if stage == "return" {
			deploy(first)
			return
		}
		deploy(second)
		r.repeatedTasks("repeated-second")
	})
	deploy("go-combined")
	reference := startupScenario(t, ctx, r.c, sdk, "reference", nil, started, release, func(string) { deploy("go-combined") })
	require.Equal(t, reference, events, "the deployments left different histories")
	summarize(t, "| First | Second | First completes a workflow after | Second | Go combined |",
		fmt.Sprintf("| %s | %s | %s | %s | %s |", first, second, strings.Join(took[first], ", "), strings.Join(took[second], ", "), strings.Join(took["go-combined"], ", ")))
}

// One process is replaced while the others stay. The replacement starts after
// fresh heartbeats of the survivors, and every service in it must find them.
func TestCassandraCombinedJoins(t *testing.T) {
	old, replacement := os.Getenv("OLD"), os.Getenv("REPLACEMENT")
	if os.Getenv("GITHUB_ACTIONS") != "true" || old == "" {
		t.Skip("requires disposable Actions services")
	}
	// The context of the test ends before its servers are stopped.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	t.Cleanup(cancel)
	r := startCombined(t, ctx)
	row := fmt.Sprintf("| %s | %s |", old, replacement)
	replace := func(cmd *exec.Cmd, process string, survivors ...string) *exec.Cmd {
		t.Helper()
		open, err := r.start()
		require.NoError(t, err)
		r.stop(cmd)
		r.heard(time.Now(), survivors...)
		since := time.Now()
		next, hosts := r.launch(process)
		for _, line := range hosts {
			t.Log(line)
			for _, survivor := range survivors {
				require.Contains(t, line, fmt.Sprint(":", memberPorts[survivor]), "%s did not find %s", process, survivor)
			}
		}
		after := r.served(since, open)
		t.Logf("%s joined %v, and completed workflows after %v", process, survivors, after)
		row += fmt.Sprintf(" %.1f s |", after.Seconds())
		return next
	}

	cassandraDeployments["old"] = []string{old + ":history+matching", old + ":frontend"}
	r.deploy("old")
	peers, frontend := r.c.peers[0], r.c.peers[1]
	replace(peers, replacement+":history+matching", "frontend")
	replace(frontend, old+":frontend", "history", "matching")

	// Rust has no Worker on Cassandra, so Go's runs beside the other roles.
	cassandraDeployments["old"] = []string{old + ":frontend+history+matching", "go:worker"}
	r.deploy("old")
	replace(r.c.peers[0], replacement+":frontend+history+matching", "worker")
	require.NoError(t, awaitRestoreFor(ctx, 2*time.Minute, "namespace deleted by a workflow of the Worker", func(context.Context) error {
		attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		_, err := op.NewOperatorServiceClient(r.c.conn).DeleteNamespace(attempt, &op.DeleteNamespaceRequest{Namespace: "doomed"})
		if status.Code(err) == codes.NotFound {
			return nil
		}
		return err
	}))
	require.NoError(t, awaitRestore(ctx, "namespace gone", func(attempt context.Context) error {
		_, err := r.c.workflow.DescribeNamespace(attempt, &wf.DescribeNamespaceRequest{Namespace: "doomed"})
		if status.Code(err) == codes.NotFound {
			return nil
		}
		return fmt.Errorf("described: %v", err)
	}))
	summarize(t, "| Old | Replacement | History and Matching join Frontend | Frontend (old version) joins them | All three join Go's Worker |", row)
}
