package main

import (
	"bytes"
	"context"
	"errors"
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
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	startupKeyspace = "startup_cert"
	startupShards   = 16
	startupQueue    = "startup"
)

func startupActivityOptions(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		// Cassandra can lose and regain its quorum in between.
		StartToCloseTimeout: 7 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 3},
	})
}

// The first run changes every kind of pending state, and leaves a timer and an
// activity open across the exchange of History. The second one cancels target.
func startupParent(ctx workflow.Context, second bool, target string) error {
	if second {
		workflow.GetSignalChannel(ctx, "finish").Receive(ctx, nil)
		return workflow.RequestCancelExternalWorkflow(ctx, target, "").Get(ctx, nil)
	}
	ctx = startupActivityOptions(ctx)
	var attempt int32
	if err := workflow.ExecuteActivity(ctx, startupFlaky).Get(ctx, &attempt); err != nil {
		return err
	}
	if attempt != 2 {
		return fmt.Errorf("activity finished in attempt %d", attempt)
	}
	child := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: workflow.GetInfo(ctx).WorkflowExecution.ID + "-child"})
	var answer string
	if err := workflow.ExecuteChildWorkflow(child, startupChild).Get(ctx, &answer); err != nil || answer != "child" {
		return fmt.Errorf("child %q: %w", answer, err)
	}
	if err := workflow.SignalExternalWorkflow(ctx, target, "", "nudge", nil).Get(ctx, nil); err != nil {
		return err
	}
	timer := workflow.NewTimer(ctx, 20*time.Second)
	if err := workflow.ExecuteActivity(ctx, "held").Get(ctx, nil); err != nil {
		return err
	}
	if err := timer.Get(ctx, nil); err != nil {
		return err
	}
	workflow.GetSignalChannel(ctx, "resume").Receive(ctx, nil)
	return workflow.NewContinueAsNewError(ctx, startupParent, true, target)
}

func startupChild(ctx workflow.Context) (string, error) {
	return "child", workflow.Sleep(ctx, time.Second)
}

func startupTarget(ctx workflow.Context) error {
	workflow.GetSignalChannel(ctx, "nudge").Receive(ctx, nil)
	ctx.Done().Receive(ctx, nil)
	return ctx.Err()
}

func startupFlaky(ctx context.Context) (int32, error) {
	attempt := activity.GetInfo(ctx).Attempt
	if attempt == 1 {
		return 0, errors.New("first attempt fails")
	}
	return attempt, nil
}

// Ordinary builds start History and Frontend on Cassandra, each in a process
// of its own, and share every mutation with Go. Owners follow one another.
func TestCassandraStartup(t *testing.T) {
	mode := os.Getenv("CASSANDRA_STARTUP")
	if os.Getenv("GITHUB_ACTIONS") != "true" || mode == "" {
		t.Skip("requires disposable Actions services")
	}
	secured := mode == "secured"
	require.NoError(t, os.Chdir("../.."))
	ctx, cancel := context.WithTimeout(t.Context(), 16*time.Minute)
	defer cancel()

	var proxy *cqlProxy
	settings := `
                hosts: 127.0.0.1
                keyspace: ` + startupKeyspace + `
                timeout: 3s`
	if secured {
		dir := os.Getenv("TLS_DIR")
		settings += `
                port: 9142
                maxConns: 4
                datacenter: datacenter1
                user: temporal
                password: startup-password
                allowedAuthenticators:
                    - org.apache.cassandra.auth.PasswordAuthenticator
                consistency:
                    default:
                        consistency: local_quorum
                        serialConsistency: local_serial
                addressTranslator:
                    translator: ""
                tls:
                    enabled: true
                    caFile: ` + dir + `/ca.pem
                    certFile: ` + dir + `/client.pem
                    keyFile: ` + dir + `/client.key
                    enableHostVerification: true
                    serverName: cassandra.test`
	} else {
		proxy = startCQLProxy(t, "127.0.0.1:9042")
		settings += fmt.Sprintf(`
                port: %d`, proxy.port)
	}
	template, err := os.ReadFile("../rust/crates/temporal-config/src/config_template_embedded.yaml")
	require.NoError(t, err)
	const postgres = `{{- else if eq $db "postgres12" "postgres12_pgx" }}`
	prefix, sql, ok := strings.Cut(string(template), postgres)
	_, visibility, found := strings.Cut(sql, "        visibility:")
	require.True(t, ok && found, "missing postgres template")
	configuration := prefix + postgres + `
        default:
            cassandra:` + settings + `
        visibility:` + visibility
	c := restoreCluster{name: "active", address: "127.0.0.1:7233", config: filepath.Join(os.Getenv("RESULTS"), "active.yaml")}
	require.NoError(t, os.WriteFile(c.config, []byte(configuration), 0600))
	c.env, err = serverEnvironment()
	require.NoError(t, err)
	c.env = append(c.env, "VISIBILITY_DBNAME=visibility_startup", "GOMAXPROCS=2", fmt.Sprintf("NUM_HISTORY_SHARDS=%d", startupShards))
	if secured {
		c.env = append(c.env, "DB=postgres12_pgx")
	}
	c.conn, err = grpc.NewClient(c.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	c.workflow = wf.NewWorkflowServiceClient(c.conn)
	defer func() {
		if err := c.close(); err != nil {
			t.Error(err)
		}
	}()
	binaries := map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}

	if secured {
		startupRefusals(t, ctx, c, configuration)
	}

	order := []string{"rust", "go"}
	if secured {
		order = []string{"go", "rust"}
	}
	// The first one also creates the cluster row and the system namespace.
	c.frontend, err = c.launch(ctx, binaries[order[0]], "frontend-first", "frontend")
	require.NoError(t, err)
	require.NoError(t, c.ready(ctx))
	c.peers = make([]*exec.Cmd, 2)
	replace := func(peer int, impl, service, label string) {
		t.Helper()
		if old := c.peers[peer]; old != nil {
			c.peers[peer] = nil
			require.NoError(t, stopRestoreServer(old), "%s before %s", service, label)
		}
		c.peers[peer], err = c.launch(ctx, binaries[impl], service+"-"+label, service)
		require.NoError(t, err)
		t.Logf("%s %s is %s pid %d", service, label, impl, c.peers[peer].Process.Pid)
	}
	replace(0, order[0], "matching", "first")
	replace(1, order[0], "history", "first")
	const ns = "startup"
	_, err = c.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)

	started, release := make(chan string, 4), make(chan struct{})
	sdk, err := client.NewLazyClient(client.Options{HostPort: c.address, Namespace: ns})
	require.NoError(t, err)
	defer sdk.Close()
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
	require.NoError(t, awaitRestore(ctx, "SDK worker started", func(context.Context) error { return w.Start() }))
	defer w.Stop()

	var reference map[string][]string
	for i, first := range order {
		second := order[1-i]
		name := first + "-" + second
		if i > 0 {
			require.NoError(t, c.swap(ctx, binaries[first], "frontend-"+name))
			replace(0, first, "matching", name)
			replace(1, first, "history", name)
		}
		events := startupScenario(t, ctx, &c, sdk, name, proxy, started, release, func(stage string) {
			impl := second
			if stage == "return" {
				impl = first
			}
			replace(1, impl, "history", name+"-"+stage)
		})
		startupPollWaits(t, ctx, &c, first+"-waits", func(between func()) {
			old := c.peers[0]
			c.peers[0] = nil
			require.NoError(t, stopRestoreServer(old))
			between()
			replace(0, first, "matching", name+"-waited")
		})
		if reference == nil {
			reference = events
		} else {
			require.Equal(t, reference, events, "owners left different histories")
		}
	}
}

// startupPollWaits polls once while no Matching runs. Frontend repeats it for
// up to a minute, so it receives a task of the next Matching.
func startupPollWaits(t *testing.T, ctx context.Context, c *restoreCluster, name string, restart func(between func())) {
	t.Helper()
	queue := &taskqueuepb.TaskQueue{Name: name}
	type answer struct {
		task *wf.PollActivityTaskQueueResponse
		err  error
	}
	polled := make(chan answer, 1)
	restart(func() {
		go func() {
			poll, cancel := context.WithTimeout(ctx, 50*time.Second)
			defer cancel()
			task, err := c.workflow.PollActivityTaskQueue(poll, &wf.PollActivityTaskQueueRequest{Namespace: "startup", TaskQueue: queue, Identity: "startup"})
			polled <- answer{task, err}
		}()
		select {
		case got := <-polled:
			t.Fatalf("the poll did not wait for Matching: %v", got.err)
		case <-time.After(3 * time.Second):
		}
	})
	started, err := c.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{Namespace: "startup", ActivityId: name, RequestId: uuid.NewString(), Identity: "startup",
		ActivityType: &commonpb.ActivityType{Name: "standalone"}, TaskQueue: queue, StartToCloseTimeout: durationpb.New(time.Minute)})
	require.NoError(t, err)
	got := <-polled
	require.NoError(t, got.err)
	require.Equal(t, started.RunId, got.task.GetActivityRunId())
	_, err = c.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: "startup", TaskToken: got.task.TaskToken, Identity: "startup"})
	require.NoError(t, err)
	t.Log(name, "poll received a task of the next Matching")
}

// startupScenario runs on one History, a second one and the first one again.
// It returns the sorted events of each run without those of workflow tasks.
func startupScenario(t *testing.T, ctx context.Context, c *restoreCluster, sdk client.Client, name string, proxy *cqlProxy, started chan string, release chan struct{}, replace func(stage string)) map[string][]string {
	const ns = "startup"
	parentID, targetID := name+"-parent", name+"-target"
	options := func(id string) client.StartWorkflowOptions {
		return client.StartWorkflowOptions{ID: id, TaskQueue: startupQueue, WorkflowTaskTimeout: 5 * time.Second, WorkflowExecutionErrorWhenAlreadyStarted: true}
	}
	var target, parent client.WorkflowRun
	require.NoError(t, awaitRestore(ctx, name+" target started", func(ctx context.Context) (err error) {
		target, err = sdk.ExecuteWorkflow(ctx, options(targetID), startupTarget)
		return startedTwice(err, func() { target = sdk.GetWorkflow(ctx, targetID, "") })
	}))
	parent, err := sdk.ExecuteWorkflow(ctx, options(parentID), startupParent, false, targetID)
	require.NoError(t, err)
	// Get follows the chain and changes the run ID of parent.
	firstRun := parent.GetRunID()
	// The same ID meets the current row of the run that is open.
	_, err = sdk.ExecuteWorkflow(ctx, options(parentID), startupParent, false, targetID)
	require.ErrorAs(t, err, new(*serviceerror.WorkflowExecutionAlreadyStarted))

	queue := &taskqueuepb.TaskQueue{Name: name + "-standalone"}
	standalone, err := c.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{Namespace: ns, ActivityId: name, RequestId: uuid.NewString(), Identity: "startup",
		ActivityType: &commonpb.ActivityType{Name: "standalone"}, TaskQueue: queue, StartToCloseTimeout: durationpb.New(9 * time.Minute)})
	require.NoError(t, err)
	poll, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	task, err := c.workflow.PollActivityTaskQueue(poll, &wf.PollActivityTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: "startup"})
	require.NoError(t, err)
	require.Equal(t, standalone.RunId, task.GetActivityRunId())

	select {
	case id := <-started:
		require.Equal(t, parentID, id)
	case <-time.After(90 * time.Second):
		t.Fatal("the parent did not reach its held activity")
	}
	replace("second")
	payload := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("standalone")}}}
	require.NoError(t, awaitRestore(ctx, name+" standalone activity completed by the second owner", func(ctx context.Context) error {
		_, err := c.workflow.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: ns, TaskToken: task.TaskToken, Identity: "startup", Result: payload})
		// An attempt with an unknown result can have completed it.
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return nil
		}
		return err
	}))
	described, err := c.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: ns, ActivityId: name, RunId: standalone.RunId, IncludeOutcome: true})
	require.NoError(t, err)
	require.Equal(t, enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED, described.GetInfo().GetStatus())
	require.True(t, proto.Equal(payload, described.GetOutcome().GetResult()), "%v", described)

	release <- struct{}{}
	resume := &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: firstRun}, SignalName: "resume", RequestId: uuid.NewString(), Identity: "startup"}
	// Both the activity and the timer have to be over, so that the signal is
	// the only write that is left.
	require.NoError(t, awaitRestore(ctx, name+" waits for its signal", func(ctx context.Context) error {
		events, err := startupEvents(ctx, sdk, parentID, firstRun)
		if err == nil && (!slices.Contains(events, "TimerFired") || strings.Count(strings.Join(events, " "), "ActivityTaskCompleted") != 2) {
			err = fmt.Errorf("still has %v", events)
		}
		if err != nil {
			return err
		}
		info, err := sdk.DescribeWorkflowExecution(ctx, parentID, firstRun)
		if err == nil && info.GetPendingWorkflowTask() != nil {
			err = errors.New("workflow task is open")
		}
		return err
	}))
	if proxy == nil {
		_, err = c.workflow.SignalWorkflowExecution(ctx, resume)
		require.NoError(t, err)
	} else {
		startupLostReply(t, ctx, c, proxy, resume)
	}
	var next string
	require.NoError(t, awaitRestore(ctx, name+" continued as new", func(ctx context.Context) error {
		info, err := sdk.DescribeWorkflowExecution(ctx, parentID, "")
		if err != nil {
			return err
		}
		next = info.GetWorkflowExecutionInfo().GetExecution().GetRunId()
		if next == firstRun {
			return errors.New("first run is still current")
		}
		return nil
	}))

	replace("return")
	finish := &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: parentID}, SignalName: "finish", RequestId: uuid.NewString(), Identity: "startup"}
	require.NoError(t, awaitRestore(ctx, name+" finish signal", func(ctx context.Context) error {
		_, err := c.workflow.SignalWorkflowExecution(ctx, finish)
		return err
	}))
	wait, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()
	require.NoError(t, parent.Get(wait, nil))
	require.ErrorAs(t, target.Get(wait, nil), new(*temporal.CanceledError))

	// Reset replaces the closed run, which terminate and delete then end.
	reset, err := c.workflow.ResetWorkflowExecution(ctx, &wf.ResetWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: next}, Reason: "startup", RequestId: uuid.NewString(),
		WorkflowTaskFinishEventId: 4, ResetReapplyExcludeTypes: []enumspb.ResetReapplyExcludeType{enumspb.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL}})
	require.NoError(t, err)
	info, err := sdk.DescribeWorkflowExecution(ctx, parentID, "")
	require.NoError(t, err)
	require.Equal(t, reset.RunId, info.GetWorkflowExecutionInfo().GetExecution().GetRunId())
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, info.GetWorkflowExecutionInfo().GetStatus())
	require.NoError(t, sdk.TerminateWorkflow(ctx, parentID, reset.RunId, "startup"))
	info, err = sdk.DescribeWorkflowExecution(ctx, parentID, reset.RunId)
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, info.GetWorkflowExecutionInfo().GetStatus())

	result := map[string][]string{}
	for label, run := range map[string][2]string{"first": {parentID, firstRun}, "second": {parentID, next}, "child": {parentID + "-child", ""}, "target": {targetID, ""}} {
		result[label], err = startupEvents(ctx, sdk, run[0], run[1])
		require.NoError(t, err)
		t.Logf("%s %s: %v", name, label, result[label])
	}
	// The reset run may or may not have finished a workflow task.
	resumed := slices.DeleteFunc(slices.Clone(result["first"]), func(e string) bool { return e != "WorkflowExecutionSignaled" })
	require.Len(t, resumed, 1, "the signal was applied twice")

	require.NoError(t, awaitRestore(ctx, name+" listed by visibility", func(ctx context.Context) error {
		list, err := c.workflow.ListWorkflowExecutions(ctx, &wf.ListWorkflowExecutionsRequest{Namespace: ns, Query: fmt.Sprintf("WorkflowId = '%s' AND ExecutionStatus != 'Running'", parentID)})
		if err == nil && len(list.Executions) != 3 {
			err = fmt.Errorf("visibility has %d closed runs", len(list.Executions))
		}
		return err
	}))
	_, err = c.workflow.DeleteWorkflowExecution(ctx, &wf.DeleteWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: parentID, RunId: reset.RunId}})
	require.NoError(t, err)
	require.NoError(t, awaitRestore(ctx, name+" deleted", func(ctx context.Context) error {
		_, err := sdk.DescribeWorkflowExecution(ctx, parentID, reset.RunId)
		if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
			return nil
		}
		return fmt.Errorf("deleted run: %v", err)
	}))
	return result
}

func startedTwice(err error, attach func()) error {
	if _, ok := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); ok {
		attach()
		return nil
	}
	return err
}

func startupEvents(ctx context.Context, sdk client.Client, id, run string) ([]string, error) {
	var events []string
	history := sdk.GetWorkflowHistory(ctx, id, run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			return nil, err
		}
		if kind := event.GetEventType().String(); !strings.HasPrefix(kind, "WorkflowTask") {
			events = append(events, kind)
		}
	}
	slices.Sort(events)
	return events, nil
}

// startupLostReply has Cassandra commit a signal and History not hear of it.
// History cannot tell, so it has to say so, take the shard again and recognize
// the request when it comes back.
func startupLostReply(t *testing.T, ctx context.Context, c *restoreCluster, proxy *cqlProxy, signal *wf.SignalWorkflowExecutionRequest) {
	t.Helper()
	namespace, err := c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: signal.Namespace})
	require.NoError(t, err)
	id := namespace.GetNamespaceInfo().GetId()
	shard := common.WorkflowIDToHistoryShard(id, signal.WorkflowExecution.WorkflowId, startupShards)
	cluster := gocql.NewCluster("127.0.0.1")
	cluster.Keyspace, cluster.NumConns = startupKeyspace, 1
	db, err := cluster.CreateSession()
	require.NoError(t, err)
	defer db.Close()
	rangeID := func() (id int64) {
		require.NoError(t, db.Query(`SELECT range_id FROM executions WHERE shard_id=? AND type=0 AND namespace_id=10000000-1000-f000-f000-000000000000 AND workflow_id='20000000-1000-f000-f000-000000000000' AND run_id=30000000-1000-f000-f000-000000000000 AND visibility_ts=946684800000 AND task_id=-11`, shard).WithContext(ctx).Scan(&id))
		return id
	}
	before := rangeID()
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	history := hs.NewHistoryServiceClient(conn)
	request := &hs.SignalWorkflowExecutionRequest{NamespaceId: id, SignalRequest: signal}
	// The batch that adds the request ID to the row of the workflow.
	key := uuid.MustParse(signal.RequestId)
	proxy.arm(func(op byte, _ string, body []byte) bool { return op == cqlBatch && bytes.Contains(body, key[:]) })
	attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	began := time.Now()
	_, err = history.SignalWorkflowExecution(attempt, request)
	requests, withheld := proxy.seen()
	t.Logf("signal with a lost reply: %v after %v", err, time.Since(began))
	require.Equal(t, 1, requests, "the write was not sent exactly once")
	require.NotEmpty(t, withheld)
	require.EqualValues(t, cqlResult, withheld[0], "the lost response was an error")
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.NoError(t, attempt.Err(), "the client gave up first")
	require.NoError(t, awaitRestore(ctx, "signal repeated after the lost reply", func(ctx context.Context) error {
		_, err := history.SignalWorkflowExecution(ctx, request)
		return err
	}))
	requests, _ = proxy.seen()
	require.Equal(t, 1, requests, "the repeated signal was written again")
	after := rangeID()
	t.Logf("shard %d went from range %d to %d", shard, before, after)
	require.Greater(t, after, before, "the shard was not taken again")
}

// startupRefusals starts Rust with what is not verified, and with logins that
// Cassandra or the configuration do not accept.
func startupRefusals(t *testing.T, ctx context.Context, c restoreCluster, configuration string) {
	t.Helper()
	const refused = "not verified in the Rust server: Cassandra with "
	for _, test := range []struct {
		name, old, new, reason string
		services               []string
	}{
		{"worker", "", "", "not implemented in the Rust server: worker", []string{"worker"}},
		{"combined", "", "", refused + "services other than", []string{"frontend", "matching"}},
		{"all", "", "", "not implemented in the Rust server: worker", nil},
		{"global", "enableGlobalNamespace: false", "enableGlobalNamespace: true", refused + "global namespaces", []string{"history"}},
		{"quorum", "consistency: local_quorum", "consistency: quorum", refused + "a consistency", []string{"frontend"}},
		{"translator", `translator: ""`, "translator: private", "address translation", []string{"history"}},
		{"verification", "enableHostVerification: true\n                    serverName: cassandra.test", "enableHostVerification: false", "enableHostVerification", []string{"history"}},
		{"authenticator", "- org.apache.cassandra.auth.PasswordAuthenticator", "- example.Other", "unexpected authenticator", []string{"history"}},
		{"password", "startup-password", "wrong-password", "", []string{"frontend"}},
	} {
		changed := strings.Replace(configuration, test.old, test.new, 1)
		require.True(t, test.old == "" || changed != configuration, test.name)
		c.config = filepath.Join(os.Getenv("RESULTS"), "refused-"+test.name+".yaml")
		require.NoError(t, os.WriteFile(c.config, []byte(changed), 0600))
		attempt, cancel := context.WithTimeout(ctx, time.Minute)
		server, err := c.launch(attempt, os.Getenv("RUST_SERVER"), "refused-"+test.name, test.services...)
		require.NoError(t, err)
		err = server.Wait()
		require.NoError(t, attempt.Err(), "%s kept running", test.name)
		cancel()
		require.Error(t, err, test.name)
		log, readErr := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", c.name+"-refused-"+test.name+".log"))
		require.NoError(t, readErr)
		require.Contains(t, string(log), test.reason, test.name)
		t.Logf("refused %s: %v", test.name, err)
	}
}
