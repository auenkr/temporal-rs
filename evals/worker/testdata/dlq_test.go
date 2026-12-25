// Overlaid into the eval command to reuse its server configuration.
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
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/rpc"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/worker/dlq"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	goDLQ    = "go-dlq"
	rustDLQ  = "rust-dlq"
	dlqQueue = "dlq-workflows"

	getDLQ    = "GetDLQTasks"
	deleteDLQ = "DeleteDLQTasks"
	addDLQ    = "AddTasks"
)

// dlqRecorder stands between the workers and the cluster.
type dlqRecorder struct {
	mu      sync.Mutex
	calls   []string
	callers map[string]bool
	// Of the next calls of a method, which then do not reach the cluster.
	errors map[string][]error
	// The call that hangs until its client is gone or the case is over.
	hang     string
	hangCall int
	hanging  chan struct{}
	release  chan struct{}
}

func (r *dlqRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.release != nil {
		close(r.release)
	}
	r.calls, r.callers, r.errors = nil, map[string]bool{}, map[string][]error{}
	r.hang, r.hanging, r.release = "", make(chan struct{}), make(chan struct{})
}

func (r *dlqRecorder) enter(ctx context.Context, method string, request proto.Message) error {
	r.mu.Lock()
	r.calls = append(r.calls, method+" "+dlqText(request))
	r.callers[headers.GetCallerInfo(ctx).CallerType] = true
	var err error
	if errs := r.errors[method]; len(errs) > 0 {
		err, r.errors[method] = errs[0], errs[1:]
	}
	hangs := false
	if r.hang == method {
		r.hangCall--
		hangs = r.hangCall == 0
	}
	hanging, release := r.hanging, r.release
	r.mu.Unlock()
	if hangs {
		close(hanging)
		select {
		case <-ctx.Done():
		case <-release:
		}
		return status.Error(codes.Unavailable, "the call was held back")
	}
	return err
}

type dlqHistory struct {
	historyservice.UnimplementedHistoryServiceServer
	*dlqRecorder
	next historyservice.HistoryServiceClient
}

func (h dlqHistory) GetDLQTasks(ctx context.Context, r *historyservice.GetDLQTasksRequest) (*historyservice.GetDLQTasksResponse, error) {
	if err := h.enter(ctx, getDLQ, r); err != nil {
		return nil, err
	}
	return h.next.GetDLQTasks(ctx, r)
}

func (h dlqHistory) DeleteDLQTasks(ctx context.Context, r *historyservice.DeleteDLQTasksRequest) (*historyservice.DeleteDLQTasksResponse, error) {
	if err := h.enter(ctx, deleteDLQ, r); err != nil {
		return nil, err
	}
	return h.next.DeleteDLQTasks(ctx, r)
}

type dlqAdmin struct {
	adminservice.UnimplementedAdminServiceServer
	*dlqRecorder
	next adminservice.AdminServiceClient
}

func (a dlqAdmin) AddTasks(ctx context.Context, r *adminservice.AddTasksRequest) (*adminservice.AddTasksResponse, error) {
	if err := a.enter(ctx, addDLQ, r); err != nil {
		return nil, err
	}
	return a.next.AddTasks(ctx, r)
}

// dlqReplay lets the component register its workflow with a replayer.
type dlqReplay struct {
	worker.Registry
	replayer worker.WorkflowReplayer
}

func (r dlqReplay) RegisterWorkflowWithOptions(w any, options workflow.RegisterOptions) {
	r.replayer.RegisterWorkflowWithOptions(w, options)
}

// dlqText is stable, unlike the output of protojson.
func dlqText(m proto.Message) string {
	data, err := protojson.Marshal(m)
	if err != nil {
		return err.Error()
	}
	var out bytes.Buffer
	if err := json.Compact(&out, data); err != nil {
		return err.Error()
	}
	return out.String()
}

func dlqPayloads(payloads *commonpb.Payloads) string {
	var out []string
	for _, p := range payloads.GetPayloads() {
		data := string(p.Data)
		if string(p.Metadata["encoding"]) != "json/plain" {
			data = hex.EncodeToString(p.Data)
		}
		var metadata []string
		for key, value := range p.Metadata {
			metadata = append(metadata, key+"="+string(value))
		}
		slices.Sort(metadata)
		out = append(out, strings.Join(metadata, ",")+" "+data)
	}
	return strings.Join(out, " | ")
}

func dlqFailure(f *failurepb.Failure) string {
	if f == nil {
		return ""
	}
	f = proto.Clone(f).(*failurepb.Failure)
	for at := f; at != nil; at = at.Cause {
		if info := at.GetActivityFailureInfo(); info != nil {
			info.Identity = ""
		}
	}
	return dlqText(f)
}

// dlqOutcome is everything that must not depend on the implementation.
type dlqOutcome struct {
	Status   string
	Failure  string
	Progress dlq.ProgressQueryResponse
	// The messages left in the DLQ, and the tasks that history got back.
	Left     []int64
	Enqueued int
	Calls    []string
	Callers  []string
	Events   []string
}

// dlqManager writes to the queues like History does when a task fails.
func dlqManager(t *testing.T) persistence.HistoryTaskQueueManager {
	factory := sql.NewFactory(config.SQL{
		PluginName: "postgres12", DatabaseName: os.Getenv("DBNAME"), User: os.Getenv("SQL_USER"), Password: os.Getenv("SQL_PASSWORD"),
		ConnectAddr: net.JoinHostPort(os.Getenv("SQL_HOST"), os.Getenv("SQL_PORT")), ConnectProtocol: "tcp", MaxConns: 2, MaxIdleConns: 2,
	}, resolver.NewNoopResolver(), "active", log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
	t.Cleanup(factory.Close)
	queues, err := factory.NewQueueV2()
	if err != nil {
		t.Fatal(err)
	}
	return persistence.NewHistoryTaskQueueManager(queues, serialization.NewSerializer())
}

// dlqTimers returns the timers in the database that contain the text, in hexadecimal.
func dlqTimers(ctx context.Context, t *testing.T, text string) []string {
	t.Helper()
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"),
		"-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "text="+text)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader("SELECT encode(data, 'hex') FROM timer_tasks WHERE position(convert_to(:'text', 'UTF8') IN data) > 0;")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	return strings.Fields(string(out))
}

// The DLQ workflow on workers in Go and in Rust, against queues that only this test uses. The timers
// in them belong to workflows that do not exist, and are not due before the test is over.
func TestDLQTakeover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	serverEnv, err := serverEnvironment()
	must(t, err)
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	// Which History the workers call.
	if history := os.Getenv("DLQ_HISTORY"); history != "" {
		impl["history"] = history
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	must(t, err)
	defer c.Kill()
	env, err := scenarios.Setup(ctx, c)
	must(t, err)
	defer env.Close()
	cli, err := client.DialContext(ctx, client.Options{
		HostPort: cluster.FrontendAddress, Namespace: env.Namespace, DataConverter: sdk.PreferProtoDataConverter,
	})
	must(t, err)
	defer cli.Close()
	ns, err := cli.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	must(t, err)
	namespaceID := ns.NamespaceInfo.Id

	dial := func(address string) *grpc.ClientConn {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		must(t, err)
		return conn
	}
	historyConn, frontendConn := dial("127.0.0.1:7234"), dial(cluster.FrontendAddress)
	defer historyConn.Close()
	defer frontendConn.Close()
	recorder := &dlqRecorder{}
	recorder.reset()
	server := grpc.NewServer()
	historyservice.RegisterHistoryServiceServer(server, dlqHistory{dlqRecorder: recorder, next: historyservice.NewHistoryServiceClient(historyConn)})
	adminservice.RegisterAdminServiceServer(server, dlqAdmin{dlqRecorder: recorder, next: adminservice.NewAdminServiceClient(frontendConn)})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	recorderAddress := listener.Addr().String()

	manager := dlqManager(t)

	component := func(conn grpc.ClientConnInterface) interface {
		RegisterWorkflow(worker.Registry)
		RegisterActivities(worker.Registry)
	} {
		admin := adminservice.NewAdminServiceClient(conn)
		return dlq.ComponentForEval(historyservice.NewHistoryServiceClient(conn), dlq.TaskClientDialerFn(
			func(_ context.Context, name string) (dlq.TaskClient, error) {
				if strings.HasSuffix(name, "-undialable") {
					return nil, serviceerror.NewUnavailable("no connection")
				}
				return dlq.AddTasksFn(func(ctx context.Context, r *adminservice.AddTasksRequest) (*adminservice.AddTasksResponse, error) {
					return admin.AddTasks(ctx, r)
				}), nil
			}))
	}
	startGo := func(t *testing.T) func() {
		conn, err := rpc.Dial(recorderAddress, nil, log.NewNoopLogger(), metrics.NoopMetricsHandler)
		must(t, err)
		system := component(conn)
		workflows := worker.New(cli, dlqQueue, worker.Options{
			Identity:                  goDLQ,
			BackgroundActivityContext: headers.SetCallerType(context.Background(), headers.CallerTypeBackgroundHigh),
		})
		system.RegisterWorkflow(workflows)
		system.RegisterActivities(workflows)
		activities := worker.New(cli, primitives.DLQActivityTQ, worker.Options{
			Identity:                  goDLQ,
			BackgroundActivityContext: headers.SetCallerType(context.Background(), headers.CallerTypePreemptable),
		})
		system.RegisterActivities(activities)
		must(t, workflows.Start())
		must(t, activities.Start())
		return func() {
			// Ends the calls in progress like the end of the process would.
			_ = conn.Close()
			activities.Stop()
			workflows.Stop()
		}
	}
	rustCommand := func(args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Getenv("DLQ_WORKER"), args...)
		cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS="+cluster.FrontendAddress, "RECORDER_ADDRESS="+recorderAddress,
			"TEMPORAL_NAMESPACE="+env.Namespace, "TASK_QUEUE="+dlqQueue, "TEMPORAL_IDENTITY="+rustDLQ)
		return cmd
	}
	startRust := func(t *testing.T) func() {
		cmd := rustCommand()
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		must(t, cmd.Start())
		return func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}
	start := map[string]func(*testing.T) func(){cluster.Go: startGo, cluster.Rust: startRust}

	// Tasks of two workflows in different shards, which are the same for every implementation.
	const shards = 4
	target := func(shard func(int32) bool) (string, int32) {
		for i := 0; ; i++ {
			id := "dlq-target-" + strconv.Itoa(i)
			if s := common.WorkflowIDToHistoryShard(namespaceID, id, shards); shard(s) {
				return id, s
			}
		}
	}
	firstID, firstShard := target(func(int32) bool { return true })
	secondID, secondShard := target(func(s int32) bool { return s != firstShard })
	due := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	runID := uuid.NewString()
	seed := func(t *testing.T, key persistence.QueueKey, count int) {
		_, err := manager.CreateQueue(ctx, &persistence.CreateQueueRequest{QueueKey: key})
		must(t, err)
		for i := range count {
			id, shard := firstID, firstShard
			if i%2 == 1 {
				id, shard = secondID, secondShard
			}
			added, err := manager.EnqueueTask(ctx, &persistence.EnqueueTaskRequest{
				QueueType: key.QueueType, SourceCluster: key.SourceCluster, TargetCluster: key.TargetCluster, SourceShardID: int(shard),
				Task: &tasks.UserTimerTask{
					WorkflowKey:         definition.NewWorkflowKey(namespaceID, id, runID),
					VisibilityTimestamp: due, TaskID: int64(100 + i), EventID: int64(5 + i),
				},
			})
			must(t, err)
			if added.Metadata.ID != int64(i) {
				t.Fatalf("message %d has ID %d", i, added.Metadata.ID)
			}
		}
	}
	left := func(t *testing.T, key persistence.QueueKey) []int64 {
		ids := []int64{}
		page, err := manager.ReadRawTasks(ctx, &persistence.ReadRawTasksRequest{QueueKey: key, PageSize: 100})
		must(t, err)
		for _, task := range page.Tasks {
			ids = append(ids, task.MessageMetadata.ID)
		}
		return ids
	}
	enqueued := func(t *testing.T) int { return len(dlqTimers(ctx, t, "dlq-target-")) }

	unavailable := func(n int) []error {
		return slices.Repeat([]error{status.Error(codes.Unavailable, "try again")}, n)
	}
	type testCase struct {
		name string
		// Messages in the queue, or -1 for no queue.
		messages int
		kind     string
		last     int64
		batch    int
		errors   map[string][]error
		// Holds back this call of the method, and then cancels the workflow or replaces the worker.
		hang     string
		hangCall int
		want     enumspb.WorkflowExecutionStatus
		left     []int64
		enqueued int
		// In the failure of the workflow.
		failure string
	}
	const completed, failed = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED
	all := []int64{0, 1, 2, 3, 4}
	cases := []testCase{
		{name: "purge", messages: 5, kind: dlq.WorkflowTypeDelete, last: 2, want: completed, left: []int64{3, 4}},
		{name: "merge", messages: 5, kind: dlq.WorkflowTypeMerge, last: 3, batch: 2, want: completed, left: []int64{4}, enqueued: 4},
		{name: "merge-part-of-batch", messages: 5, kind: dlq.WorkflowTypeMerge, last: 2, want: completed, left: []int64{3, 4}, enqueued: 3},
		{name: "merge-empty", messages: 0, kind: dlq.WorkflowTypeMerge, last: 2, want: completed, left: []int64{}},
		// One message, because Go picks the shard that gets the error at random.
		{name: "merge-retries", messages: 1, kind: dlq.WorkflowTypeMerge, want: completed, left: []int64{}, enqueued: 1,
			errors: map[string][]error{getDLQ: unavailable(2), addDLQ: unavailable(1), deleteDLQ: unavailable(2)}},
		{name: "merge-gives-up", messages: 5, kind: dlq.WorkflowTypeMerge, last: 3, batch: 2, want: failed, left: all, failure: "try again",
			errors: map[string][]error{getDLQ: unavailable(10)}},
		{name: "purge-no-queue", messages: -1, kind: dlq.WorkflowTypeDelete, last: 2, want: failed, failure: "DeleteDLQTasks failed"},
		{name: "merge-not-found", messages: 5, kind: dlq.WorkflowTypeMerge, last: 2, want: failed, left: all, failure: "GetDLQTasks failed",
			errors: map[string][]error{getDLQ: {status.Error(codes.NotFound, "gone")}}},
		{name: "merge-refused", messages: 1, kind: dlq.WorkflowTypeMerge, want: failed, left: []int64{0}, failure: "AddTasks failed while re-enqueuing tasks to shard",
			errors: map[string][]error{addDLQ: {status.Error(codes.InvalidArgument, "bad task")}}},
		{name: "undialable", messages: 5, kind: dlq.WorkflowTypeMerge, last: 2, want: failed, left: all, failure: "unable to dial admin service for cluster"},
		{name: "unknown-type", messages: 5, kind: "unknown", want: failed, left: all, failure: "dlq-error-type-invalid-workflow-type"},
		{name: "negative-batch", messages: 5, kind: dlq.WorkflowTypeMerge, last: 2, batch: -1, want: failed, left: all, failure: "Invalid batch size of -1"},
		{name: "large-batch", messages: 5, kind: dlq.WorkflowTypeMerge, last: 2, batch: 1001, want: failed, left: all, failure: "must be less than or equal to 1000"},
		{name: "cancel", messages: 5, kind: dlq.WorkflowTypeMerge, last: 2, hang: getDLQ, hangCall: 1, want: enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, left: all},
	}

	run := func(t *testing.T, test testCase, sides ...string) dlqOutcome {
		ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		recorder.reset()
		// Names both the queue and the workflow.
		source := "m7-dlq-" + uuid.NewString()[:8]
		if test.name == "undialable" {
			source += "-undialable"
		}
		key := persistence.QueueKey{
			QueueType: persistence.QueueTypeHistoryDLQ, Category: tasks.CategoryTimer, SourceCluster: source, TargetCluster: "active",
		}
		if test.messages >= 0 {
			seed(t, key, test.messages)
		}
		enqueuedBefore := enqueued(t)
		recorder.mu.Lock()
		for method, errs := range test.errors {
			recorder.errors[method] = slices.Clone(errs)
		}
		recorder.hang, recorder.hangCall = test.hang, test.hangCall
		hanging := recorder.hanging
		recorder.mu.Unlock()

		stop := start[sides[0]](t)
		defer func() { stop() }()
		dlqKey := dlq.Key{TaskCategoryID: tasks.CategoryIDTimer, SourceCluster: source, TargetCluster: "active"}
		params := dlq.WorkflowParams{WorkflowType: test.kind}
		if test.kind == dlq.WorkflowTypeMerge {
			params.MergeParams = dlq.MergeParams{Key: dlqKey, MaxMessageID: test.last, BatchSize: test.batch}
		} else {
			params.DeleteParams = dlq.DeleteParams{Key: dlqKey, MaxMessageID: test.last}
		}
		execution, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: source, TaskQueue: dlqQueue}, dlq.WorkflowName, params)
		must(t, err)
		if test.hang != "" {
			select {
			case <-hanging:
			case <-ctx.Done():
				t.Fatalf("no call %d of %s", test.hangCall, test.hang)
			}
			if len(sides) == 1 {
				must(t, cli.CancelWorkflow(ctx, source, ""))
			} else {
				stop()
				stop = func() {}
				stop = start[sides[1]](t)
			}
		}
		_ = execution.Get(ctx, nil)
		must(t, ctx.Err())

		var out dlqOutcome
		description, err := cli.DescribeWorkflowExecution(ctx, source, "")
		must(t, err)
		out.Status = description.WorkflowExecutionInfo.Status.String()
		value, err := cli.QueryWorkflow(ctx, source, "", dlq.QueryTypeProgress)
		must(t, err)
		must(t, value.Get(&out.Progress))
		stop()
		stop = func() {}

		history := &historypb.History{}
		workers := map[string]bool{}
		events := cli.GetWorkflowHistory(ctx, source, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			event, err := events.Next()
			must(t, err)
			history.Events = append(history.Events, event)
			text := event.EventType.String()
			switch event.EventType {
			case enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
				workers[event.GetWorkflowTaskCompletedEventAttributes().Identity] = true
			case enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED:
				t.Errorf("a workflow task failed: %v", event)
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
				a := event.GetActivityTaskScheduledEventAttributes()
				text += fmt.Sprintf(" %s %s on %s: %s; %v %v %v %v; %s", a.ActivityId, a.ActivityType.Name, a.TaskQueue.Name, dlqPayloads(a.Input),
					a.ScheduleToCloseTimeout.AsDuration(), a.ScheduleToStartTimeout.AsDuration(), a.StartToCloseTimeout.AsDuration(),
					a.HeartbeatTimeout.AsDuration(), dlqText(a.RetryPolicy))
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
				a := event.GetActivityTaskStartedEventAttributes()
				text += fmt.Sprintf(" attempt %d after %s", a.Attempt, dlqFailure(a.LastFailure))
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
				text += " " + dlqPayloads(event.GetActivityTaskCompletedEventAttributes().Result)
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
				a := event.GetActivityTaskFailedEventAttributes()
				text += " " + a.RetryState.String() + " " + dlqFailure(a.Failure)
			case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
				text += " " + dlqPayloads(event.GetWorkflowExecutionCompletedEventAttributes().Result)
			case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED:
				text += " " + dlqPayloads(event.GetWorkflowExecutionCanceledEventAttributes().Details)
			case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED:
				a := event.GetWorkflowExecutionFailedEventAttributes()
				out.Failure = dlqFailure(a.Failure)
				text += " " + a.RetryState.String()
			}
			out.Events = append(out.Events, text)
		}
		for _, side := range sides {
			if name := map[string]string{cluster.Go: goDLQ, cluster.Rust: rustDLQ}[side]; !workers[name] {
				t.Errorf("%s has not worked on the workflow, only %v", name, workers)
			}
		}

		// Both read what either has written.
		encoded, err := proto.Marshal(history)
		must(t, err)
		replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: sdk.PreferProtoDataConverter})
		must(t, err)
		component(historyConn).RegisterWorkflow(dlqReplay{replayer: replayer})
		if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), history); err != nil {
			t.Errorf("Go cannot replay it: %v", err)
		}
		cmd := rustCommand("--replay")
		cmd.Stdin = bytes.NewReader(encoded)
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("Rust cannot replay it: %v: %s", err, output)
		}

		if test.messages >= 0 {
			out.Left = left(t, key)
		}
		out.Enqueued = enqueued(t) - enqueuedBefore
		recorder.mu.Lock()
		// Go calls the shards of a batch in any order.
		out.Calls = slices.Clone(recorder.calls)
		slices.Sort(out.Calls)
		for caller := range recorder.callers {
			out.Callers = append(out.Callers, caller)
		}
		recorder.mu.Unlock()

		queueName := key.GetQueueName()
		plain := func(text string) string {
			return strings.ReplaceAll(strings.ReplaceAll(text, queueName, "QUEUE"), source, "SOURCE")
		}
		out.Failure, out.Progress.DlqKey.SourceCluster = plain(out.Failure), plain(out.Progress.DlqKey.SourceCluster)
		for _, texts := range [][]string{out.Calls, out.Events} {
			for i := range texts {
				texts[i] = plain(texts[i])
			}
		}

		if out.Status != test.want.String() || !strings.Contains(out.Failure, test.failure) || (test.failure == "") != (out.Failure == "") {
			t.Errorf("%s with %q, want %s with %q", out.Status, out.Failure, test.want, test.failure)
		}
		if !slices.Equal(out.Left, test.left) || out.Enqueued != test.enqueued {
			t.Errorf("messages %v left and %d tasks enqueued, want %v and %d", out.Left, out.Enqueued, test.left, test.enqueued)
		}
		if len(out.Calls) > 0 && !slices.Equal(out.Callers, []string{headers.CallerTypePreemptable}) {
			t.Errorf("calls of type %v", out.Callers)
		}
		return out
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			outcomes := map[string]string{}
			for _, side := range []string{cluster.Go, cluster.Rust} {
				t.Run(side, func(t *testing.T) {
					data, err := json.MarshalIndent(run(t, test, side), "", "  ")
					must(t, err)
					outcomes[side] = string(data)
				})
			}
			goLines, rustLines := strings.Split(outcomes[cluster.Go], "\n"), strings.Split(outcomes[cluster.Rust], "\n")
			for i := range max(len(goLines), len(rustLines)) {
				var g, r string
				if i < len(goLines) {
					g = goLines[i]
				}
				if i < len(rustLines) {
					r = rustLines[i]
				}
				if g != r {
					t.Errorf("line %d differs\nGo:   %s\nRust: %s", i, g, r)
				}
			}
			if !t.Failed() {
				t.Logf("the same on both sides: %s", outcomes[cluster.Go])
			}
		})
	}

	// The first worker dies when one shard has its part of the first batch and the other has not. The
	// second one enqueues the whole batch again.
	for _, sides := range [][]string{{cluster.Go, cluster.Rust}, {cluster.Rust, cluster.Go}} {
		t.Run("takeover-"+sides[0]+"-"+sides[1], func(t *testing.T) {
			out := run(t, testCase{
				name: "takeover", messages: 5, kind: dlq.WorkflowTypeMerge, last: 3, batch: 2, hang: addDLQ, hangCall: 2,
				want: completed, left: []int64{4}, enqueued: 5,
			}, sides...)
			if p := out.Progress; p.MaxMessageIDToProcess != 3 || p.LastProcessedMessageID != 3 || p.NumberOfMessagesProcessed != 4 {
				t.Errorf("progress: %+v", p)
			}
		})
	}

	// The activities of the workflow above do not send heartbeats, so that History has to tell the worker
	// about the cancellation. Here the workflow waits for the activity to notice.
	t.Run("cancel-command", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		const queue = "cancel-command"
		started := make(chan struct{}, 1)
		w := worker.New(cli, queue, worker.Options{})
		w.RegisterActivityWithOptions(func(ctx context.Context) error {
			started <- struct{}{}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(30 * time.Second):
				return temporal.NewNonRetryableApplicationError("the worker was not told", "NotTold", nil)
			}
		}, activity.RegisterOptions{Name: "wait"})
		w.RegisterWorkflowWithOptions(func(ctx workflow.Context) (string, error) {
			activityCtx, cancel := workflow.WithCancel(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
				StartToCloseTimeout: time.Minute, WaitForCancellation: true,
			}))
			future := workflow.ExecuteActivity(activityCtx, "wait")
			workflow.GetSignalChannel(ctx, "cancel").Receive(ctx, nil)
			cancel()
			err := future.Get(ctx, nil)
			if temporal.IsCanceledError(err) {
				return "canceled", nil
			}
			return fmt.Sprint(err), nil
		}, workflow.RegisterOptions{Name: "cancel-command"})
		must(t, w.Start())
		defer w.Stop()
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue + "-" + uuid.NewString()[:8], TaskQueue: queue}, "cancel-command")
		must(t, err)
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("the activity has not started")
		}
		must(t, cli.SignalWorkflow(ctx, run.GetID(), "", "cancel", nil))
		var result string
		must(t, run.Get(ctx, &result))
		if result != "canceled" {
			t.Errorf("the activity ended with %q", result)
		}
	})
}
