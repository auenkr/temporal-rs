// Overlaid into the eval command to reuse its server configuration.
package main

import (
	"bytes"
	"context"
	dbsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc"
	"math"
	"net"
	"os"
	"os/exec"
	"reflect"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/mysql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/scanner"
	scannerhistory "go.temporal.io/server/service/worker/scanner/history"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	scannerID       = "temporal-sys-tq-scanner"
	scannerWorkflow = "temporal-sys-tq-scanner-workflow"
	scannerQueue    = "temporal-sys-tq-scanner-taskqueue-0"
	scanStopped     = "scan stopped: "
	// The tasks that the test holds locks on.
	lockedTasks = 900_000
)

// scannerQueueFixture is a task queue, and what a scan must leave of it.
type scannerQueueFixture struct {
	name string
	// Hours since the last update.
	idle int
	// Hours until each task expires, 0 for never.
	expiries []int
	firstID  int64
	subqueue int
	assigned bool
	want     scannerQueueState
}

type scannerQueueState struct {
	Exists  bool
	RangeID int64
	Tasks   []int64
}

func hours(n, count int) []int {
	out := make([]int, count)
	for i := range out {
		out[i] = n
	}
	return out
}

func scannerFixtures() []scannerQueueFixture {
	kept := func(ids ...int64) scannerQueueState { return scannerQueueState{Exists: true, RangeID: 7, Tasks: ids} }
	fixtures := []scannerQueueFixture{
		{name: "expired", idle: 49, expiries: hours(-1, 20)},
		{name: "expired-in-use", idle: 47, expiries: hours(-1, 20), want: kept()},
		{name: "empty", idle: 49},
		{name: "empty-in-use", idle: 47, want: kept()},
		{name: "live", idle: 49, expiries: []int{24, 24}, want: kept(1, 2)},
		{name: "no-expiry", idle: 49, expiries: []int{0}, want: kept(1)},
		{name: "mixed", idle: 49, expiries: []int{-1, -1, 24, -1}, want: kept(1, 2, 3, 4)},
		{name: "live-in-second-batch", idle: 49, expiries: append(hours(-1, 18), 24), want: kept(17, 18, 19)},
		{name: "live-after-full-batch", idle: 49, expiries: append(hours(-1, 16), 24), want: kept(17)},
		{name: "deferred", idle: 49, expiries: hours(-1, 300)},
		{name: "deferred-live", idle: 49, expiries: append(hours(-1, 272), 24), want: kept(273)},
		{name: "assigned", idle: 49, expiries: hours(-1, 2), assigned: true, want: kept()},
		{name: "temporal-sys-tl-scanner-taskqueue-0", idle: 49, expiries: hours(-1, 2), want: kept()},
		// Go only looks at the main subqueue, and leaves the tasks of others without their queue.
		{name: "other-subqueue", idle: 49, expiries: hours(24, 2), subqueue: 1, want: scannerQueueState{Tasks: []int64{1, 2}}},
	}
	for i := range 70 {
		fixtures = append(fixtures, scannerQueueFixture{name: fmt.Sprintf("page-%d", i), idle: 49})
	}
	return fixtures
}

func scannerText(m proto.Message) string {
	data, err := protojson.Marshal(m)
	if err != nil {
		return err.Error()
	}
	// The output of protojson has random spaces.
	var out bytes.Buffer
	if err := json.Compact(&out, data); err != nil {
		return err.Error()
	}
	return out.String()
}

// output collects what a process prints.
type output struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	_, _ = os.Stdout.Write(p)
	return o.text.Write(p)
}

func (o *output) scans() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []string
	for line := range strings.Lines(o.text.String()) {
		if _, stats, ok := strings.Cut(line, scanStopped); ok {
			out = append(out, strings.TrimSpace(stats))
		}
	}
	return out
}

// scannerWorker is a running worker in either language.
type scannerWorker struct {
	// What each scan that is over has deleted.
	scans func() []string
	stop  func()
}

func scannerTasks(t *testing.T) persistence.TaskManager {
	t.Helper()
	if os.Getenv("DBNAME") != "temporal_scanner_eval" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("scanner requires its isolated loopback database")
	}
	address := net.JoinHostPort(os.Getenv("SQL_HOST"), os.Getenv("SQL_PORT"))
	factory := sql.NewFactory(config.SQL{
		PluginName: os.Getenv("SQL_PLUGIN"), DatabaseName: os.Getenv("DBNAME"), User: os.Getenv("SQL_USER"), Password: os.Getenv("SQL_PASSWORD"),
		ConnectAddr: address, ConnectProtocol: "tcp", MaxConns: 10, MaxIdleConns: 10,
		// The default of the server. With 0, listing the task queues in Go never ends.
		TaskScanPartitions: 1,
	}, resolver.NewNoopResolver(), "active", log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
	t.Cleanup(func() { factory.Close() })
	store, err := factory.NewTaskStore()
	if err != nil {
		t.Fatal(err)
	}
	return persistence.NewTaskManager(store, serialization.NewSerializer())

}

// Execute the original Go worker in its own process so SIGKILL cannot run SDK cleanup.
func TestScannerCrashWorker(t *testing.T) {
	namespace := os.Getenv("SCANNER_CRASH_NAMESPACE")
	if !strings.HasPrefix(namespace, "evals-") {
		t.Skip("only run in the scanner crash subprocess")
	}
	cli, err := client.DialContext(t.Context(), client.Options{HostPort: cluster.FrontendAddress, Namespace: namespace, DataConverter: sdk.PreferProtoDataConverter})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	if strings.HasPrefix(os.Getenv("SCENARIO"), "history-kill-go-") {
		scanStore(t.Context(), t, cli, namespace, "go", false, nil, nil)
		return
	}
	w := scanner.WorkerForEval(cli, scannerTasks(t), metrics.NoopMetricsHandler, cluster.Go)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	<-t.Context().Done()
}

// Seed and inspect only the disposable scanner queues.
func scannerInventory(ctx context.Context, tasks persistence.TaskManager) (
	func(*testing.T, string, scannerQueueFixture),
	func(*testing.T, string, scannerQueueFixture) scannerQueueState,
) {
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const taskType = enumspb.TASK_QUEUE_TYPE_WORKFLOW
	seed := func(t *testing.T, namespaceID string, f scannerQueueFixture) {
		now := time.Now().UTC()
		info := &persistencespb.TaskQueueInfo{
			NamespaceId: namespaceID, Name: f.name, TaskType: taskType, Kind: enumspb.TASK_QUEUE_KIND_NORMAL,
			LastUpdateTime: timestamppb.New(now.Add(-time.Duration(f.idle) * time.Hour)),
		}
		if f.assigned {
			info.ExclusiveWorkerAssignment = &persistencespb.ExclusiveWorkerAssignment{WorkflowId: "somebody"}
		}
		_, err := tasks.CreateTaskQueue(ctx, &persistence.CreateTaskQueueRequest{RangeID: 7, TaskQueueInfo: info})
		must(t, err)
		var all []*persistencespb.AllocatedTaskInfo
		for i, expiry := range f.expiries {
			data := &persistencespb.TaskInfo{NamespaceId: namespaceID, WorkflowId: "nobody", RunId: uuid.NewString(), CreateTime: timestamppb.New(now)}
			if expiry != 0 {
				data.ExpiryTime = timestamppb.New(now.Add(time.Duration(expiry) * time.Hour))
			}
			all = append(all, &persistencespb.AllocatedTaskInfo{TaskId: max(f.firstID, 1) + int64(i), Data: data})
		}
		for len(all) > 0 {
			n := min(len(all), 100)
			subqueues := make([]int, n)
			for i := range subqueues {
				subqueues[i] = f.subqueue
			}
			_, err := tasks.CreateTasks(ctx, &persistence.CreateTasksRequest{
				TaskQueueInfo: &persistence.PersistedTaskQueueInfo{RangeID: 7, Data: info}, Tasks: all[:n], Subqueues: subqueues,
			})
			must(t, err)
			all = all[n:]
		}
	}
	state := func(t *testing.T, namespaceID string, f scannerQueueFixture) scannerQueueState {
		var out scannerQueueState
		queue, err := tasks.GetTaskQueue(ctx, &persistence.GetTaskQueueRequest{NamespaceID: namespaceID, TaskQueue: f.name, TaskType: taskType})
		var missing *serviceerror.NotFound
		if !errors.As(err, &missing) {
			must(t, err)
			out.Exists, out.RangeID = true, queue.RangeID
		}
		page, err := tasks.GetTasks(ctx, &persistence.GetTasksRequest{
			NamespaceID: namespaceID, TaskQueue: f.name, TaskType: taskType, ExclusiveMaxTaskID: math.MaxInt64, PageSize: 1000, Subqueue: f.subqueue,
		})
		must(t, err)
		for _, task := range page.Tasks {
			out.Tasks = append(out.Tasks, task.TaskId)
		}
		return out
	}
	return seed, state
}

func TestTaskQueueScanner(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 28*time.Minute)
	defer cancel()
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	eventually := func(t *testing.T, what string, limit time.Duration, done func() bool) {
		t.Helper()
		for start := time.Now(); !done(); time.Sleep(100 * time.Millisecond) {
			if time.Since(start) > limit || ctx.Err() != nil {
				t.Fatalf("timed out: %s", what)
			}
		}
	}
	serverEnv, err := serverEnvironment()
	must(t, err)
	pgx := os.Getenv("SQL_PLUGIN") == "postgres12_pgx"
	if pgx {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" ||
			os.Getenv("DBNAME") != "temporal_scanner_eval" || os.Getenv("VISIBILITY_DBNAME") != "temporal_scanner_eval_visibility" {
			t.Fatal("pgx scanner requires disposable Actions PostgreSQL")
		}
		serverEnv = append(serverEnv, "DB=postgres12_pgx")
	}
	if os.Getenv("SQL_PLUGIN") == "mysql8" {
		serverEnv = append(serverEnv, "DB=mysql8", "MYSQL_SEEDS="+os.Getenv("SQL_HOST"), "MYSQL_USER="+os.Getenv("SQL_USER"), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD"))
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	if host := os.Getenv("IMPORT_HISTORY"); host != "" {
		if (host != cluster.Go && host != cluster.Rust) || os.Getenv("STAGING_SCANNER") == "" || os.Getenv("GITHUB_ACTIONS") != "true" {
			t.Fatal("expected isolated scanner import")
		}
		template, err := os.ReadFile(os.Getenv("GITHUB_WORKSPACE") + "/rust/crates/temporal-config/src/config_template_embedded.yaml")
		must(t, err)
		config := t.TempDir() + "/global.yaml"
		must(t, os.WriteFile(config, []byte(strings.Replace(string(template), "enableGlobalNamespace: false", "enableGlobalNamespace: true", 1)), 0600))
		serverEnv = append(serverEnv, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+config)
		impl["history"] = host
	}
	tasks := scannerTasks(t) // Check the isolated store before enabling any poller.
	ns := "evals-global-" + uuid.NewString()
	scenario := os.Getenv("SCENARIO")
	perHost := scenario == "history-host"
	cross := scenario == "history-cross" || perHost
	if perHost {
		serverEnv = append(serverEnv, "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1")
	}
	historyServer := cross || scenario == "history-server" || scenario == "history-shutdown" || scenario == "history-disabled"
	if historyServer {
		impl["worker"] = cluster.Rust
		serverEnv = append(serverEnv, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns)
		if scenario != "history-disabled" {
			serverEnv = append(serverEnv, "TEMPORAL_WORKER_HISTORY_SCANNER_EVAL=1")
		}
		if cross {
			serverEnv = append(serverEnv, "TEMPORAL_WORKER_SCANNER_EVAL=1")
		}
	}
	server := os.Getenv("SCENARIO") == "server"
	if server {
		impl["worker"] = cluster.Rust
		serverEnv = append(serverEnv, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_SCANNER_EVAL=1")
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	must(t, err)
	defer c.Kill()
	if pgx {
		for _, role := range cluster.Services {
			pid := c.PIDs()[role]
			environ, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
			must(t, err)
			if !bytes.Contains(environ, []byte("DB=postgres12_pgx\x00")) || bytes.Contains(environ, []byte("DB=postgres12\x00")) {
				t.Fatalf("unexpected PostgreSQL plugin for %s pid=%d", role, pid)
			}
			t.Logf("verified pgx role=%s impl=%s pid=%d", role, impl[role], pid)
		}
	}

	address := net.JoinHostPort(os.Getenv("SQL_HOST"), os.Getenv("SQL_PORT"))

	seed, state := scannerInventory(ctx, tasks)
	check := func(t *testing.T, namespaceID string, fixtures []scannerQueueFixture) {
		t.Helper()
		for _, f := range fixtures {
			if got := state(t, namespaceID, f); !reflect.DeepEqual(got, f.want) {
				t.Errorf("%s: %+v, want %+v", f.name, got, f.want)
			}
		}
	}

	// A namespace for each run, because the workflow ID and the task queue are always the same.
	setup := func(t *testing.T) (client.Client, string) {
		env, err := scenarios.Setup(ctx, c)
		must(t, err)
		t.Cleanup(env.Close)
		cli, err := client.DialContext(ctx, client.Options{
			HostPort: cluster.FrontendAddress, Namespace: env.Namespace, DataConverter: sdk.PreferProtoDataConverter,
		})
		must(t, err)
		t.Cleanup(cli.Close)
		return cli, env.Namespace
	}
	rustCommand := func(namespace string, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Getenv("SCANNER_WORKER"), args...)
		cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS="+cluster.FrontendAddress, "TEMPORAL_NAMESPACE="+namespace, "TEMPORAL_IDENTITY="+cluster.Rust)
		cmd.Stderr = os.Stderr
		return cmd
	}
	startWorker := func(t *testing.T, side string, cli client.Client, namespace string) scannerWorker {
		var once sync.Once
		if side == cluster.Go {
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			work := scanner.WorkerForEval(cli, tasks, handler, cluster.Go)
			must(t, work.Start())
			w := scannerWorker{stop: func() { once.Do(work.Stop) }, scans: func() []string {
				snapshot := capture.Snapshot()
				deletedTasks, deletedQueues := snapshot[metrics.TaskDeletedCount.Name()], snapshot[metrics.TaskQueueDeletedCount.Name()]
				var out []string
				for i := range min(len(deletedTasks), len(deletedQueues)) {
					out = append(out, fmt.Sprintf("%v tasks and %v task queues deleted", deletedTasks[i].Value, deletedQueues[i].Value))
				}
				return out
			}}
			t.Cleanup(w.stop)
			return w
		}
		out := &output{}
		cmd := rustCommand(namespace)
		cmd.Stdout = out
		must(t, cmd.Start())
		w := scannerWorker{scans: out.scans, stop: func() {
			once.Do(func() {
				_ = cmd.Process.Signal(syscall.SIGINT)
				_ = cmd.Wait()
			})
		}}
		t.Cleanup(w.stop)
		return w
	}
	// Without the schedule, whose first run can be 12 hours away.
	startWorkflow := func(t *testing.T, cli client.Client) client.WorkflowRun {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: scannerID, TaskQueue: scannerQueue}, scannerWorkflow)
		must(t, err)
		return run
	}

	// A second attempt can have to wait for the heartbeat timeout of 5 minutes.
	finish := func(t *testing.T, run client.WorkflowRun) {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 8*time.Minute)
		defer cancel()
		must(t, run.Get(ctx, nil))
	}

	// The history without what is different in every run. Go and Rust must both be able to replay it.
	readHistory := func(t *testing.T, cli client.Client, namespace, id string) ([]string, map[string]bool) {
		all := &historypb.History{}
		var out []string
		workers := map[string]bool{}
		events := cli.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			event, err := events.Next()
			must(t, err)
			all.Events = append(all.Events, event)
			text := event.EventType.String()
			switch event.EventType {
			case enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED:
				t.Errorf("a workflow task failed: %v", event)
			case enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
				a := event.GetWorkflowTaskCompletedEventAttributes()
				workers[a.Identity] = true
				text += fmt.Sprintf(" %v", a.SdkMetadata.GetLangUsedFlags())
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
				text += " " + scannerText(event.GetActivityTaskScheduledEventAttributes())
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
				a := event.GetActivityTaskStartedEventAttributes()
				workers[a.Identity] = true
				text += fmt.Sprintf(" attempt %d", a.Attempt)
				if a.LastFailure != nil {
					t.Logf("the attempt before ended with %s", scannerText(a.LastFailure))
				}
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
				text += " " + scannerText(orEmpty(event.GetActivityTaskCompletedEventAttributes().Result))
			case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
				text += " " + scannerText(orEmpty(event.GetWorkflowExecutionCompletedEventAttributes().Result))
			case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED:
				text += " " + scannerText(orEmpty(event.GetWorkflowExecutionCanceledEventAttributes().Details))
			}
			out = append(out, text)
		}
		replayer := worker.NewWorkflowReplayer()
		scanner.RegisterForEval(replayer)
		scanner.RegisterHistoryForEval(replayer)
		if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), all); err != nil {
			t.Errorf("Go cannot replay it: %v", err)
		}
		encoded, err := proto.Marshal(all)
		must(t, err)
		cmd := rustCommand(namespace, "--replay")
		cmd.Stdin = bytes.NewReader(encoded)
		if err := cmd.Run(); err != nil {
			t.Errorf("Rust cannot replay it: %v", err)
		}
		return out, workers
	}
	history := func(t *testing.T, cli client.Client, namespace string) ([]string, map[string]bool) {
		id := scannerID
		if strings.HasPrefix(scenario, "history") {
			id = "temporal-sys-history-scanner"
		}
		if historyServer {
			id = "eval-history-server"
		}
		return readHistory(t, cli, namespace, id)
	}
	same := func(t *testing.T, outcomes map[string][]string) {
		t.Helper()
		g, r := outcomes[cluster.Go], outcomes[cluster.Rust]
		if len(g) == 0 || !reflect.DeepEqual(g, r) {
			t.Errorf("Go:\n%s\nRust:\n%s", strings.Join(g, "\n"), strings.Join(r, "\n"))
			return
		}
		t.Logf("the same on both sides:\n%s", strings.Join(g, "\n"))
	}
	sides := []string{cluster.Go, cluster.Rust}
	if scenario == "execution-read" {
		t.Run(scenario, func(t *testing.T) {
			cli, namespace := setup(t)
			executionRead(ctx, t, cli, namespace, rustCommand)
		})
		return
	}

	if historyServer {
		t.Run(scenario, func(t *testing.T) {
			cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
			must(t, err)
			defer cli.Close()
			svc := cli.WorkflowService()
			_, err = svc.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
			must(t, err)
			pid := c.PIDs()["worker"]
			actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
			must(t, err)
			binary, err := os.Stat(os.Getenv("RUST_SERVER"))
			must(t, err)
			if !os.SameFile(actual, binary) {
				t.Fatal("expected real Rust server")
			}
			starter := fmt.Sprintf("temporal-system@rust-global-%d@%s", pid, ns)
			owner, defaultOwner := starter, starter
			if perHost {
				hostname, err := os.Hostname()
				must(t, err)
				defaultOwner = "temporal-system@" + hostname
				owner = "temporal-system@127.0.0.1:7239"
			}
			const queue = "temporal-sys-history-scanner-taskqueue-0"
			const cron = "temporal-sys-history-scanner"
			enabled := scenario != "history-disabled"
			pollers := func(namespace, q string, kind enumspb.TaskQueueType) (int, error) {
				r, err := svc.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{Namespace: namespace, TaskQueue: &taskqueuepb.TaskQueue{Name: q}, TaskQueueType: kind})
				if err != nil {
					return 0, err
				}
				want := owner
				if q == "default-worker-tq" {
					want = defaultOwner
				}
				for _, p := range r.Pollers {
					if p.Identity != want {
						t.Fatalf("unexpected %s poller %s, want %s", q, p.Identity, want)
					}
				}
				return len(r.Pollers), nil
			}
			eventually(t, "global worker active", 2*time.Minute, func() bool {
				n, err := pollers(ns, "default-worker-tq", enumspb.TASK_QUEUE_TYPE_WORKFLOW)
				return err == nil && n == 1
			})
			verify := func() {
				for _, kind := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
					want := 0
					if enabled {
						want = 1
					}
					n, err := pollers(ns, queue, kind)
					must(t, err)
					if n != want {
						t.Fatalf("%v owners %d expected %d", kind, n, want)
					}
					t.Logf("%s %v owners %d", owner, kind, n)
					n, err = pollers("temporal-system", queue, kind)
					must(t, err)
					if n != 0 {
						t.Fatalf("unexpected production owners %d", n)
					}
				}
			}
			if !enabled {
				verify()
				for _, kind := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
					for _, name := range []string{ns, "temporal-system"} {
						n, err := pollers(name, scannerQueue, kind)
						must(t, err)
						if n != 0 {
							t.Fatalf("unexpected task scanner owner in %s", name)
						}
					}
				}
				_, err := cli.DescribeWorkflowExecution(ctx, cron, "")
				var missing *serviceerror.NotFound
				if !errors.As(err, &missing) {
					t.Fatalf("expected no History cron, got %v", err)
				}
				_, err = cli.DescribeWorkflowExecution(ctx, scannerID, "")
				if !errors.As(err, &missing) {
					t.Fatalf("expected no task queue cron, got %v", err)
				}
				must(t, c.StopService("worker"))
				return
			}
			var cronRun string
			eventually(t, "automatic History cron", time.Minute, func() bool {
				state, err := cli.DescribeWorkflowExecution(ctx, cron, "")
				if err != nil {
					return false
				}
				cronRun = state.WorkflowExecutionInfo.Execution.RunId
				return cronRun != ""
			})
			e, err := cli.GetWorkflowHistory(ctx, cron, cronRun, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
			must(t, err)
			a := e.GetWorkflowExecutionStartedEventAttributes()
			if a.GetCronSchedule() != "0 */12 * * *" || a.GetIdentity() != starter || a.GetTaskQueue().GetName() != queue || a.GetWorkflowType().GetName() != "temporal-sys-history-scanner-workflow" || a.GetWorkflowRunTimeout().AsDuration() != 0 {
				t.Fatalf("unexpected History cron %v", a)
			}
			t.Logf("registered History cron %s by %s", cronRun, starter)
			verify()
			if cross {
				for _, kind := range []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY} {
					eventually(t, "task queue scanner owner", time.Minute, func() bool {
						n, err := pollers(ns, scannerQueue, kind)
						return err == nil && n == 1
					})
					for _, q := range []string{scannerQueue, "temporal-sys-executions-scanner-taskqueue-0"} {
						n, err := pollers("temporal-system", q, kind)
						must(t, err)
						if n != 0 {
							t.Fatalf("stock scanner owner on %s", q)
						}
					}
					n, err := pollers(ns, "temporal-sys-executions-scanner-taskqueue-0", kind)
					must(t, err)
					if n != 0 {
						t.Fatal("executions scanner unexpectedly enabled")
					}
				}
				first, err := cli.GetWorkflowHistory(ctx, scannerID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
				must(t, err)
				started := first.GetWorkflowExecutionStartedEventAttributes()
				if started.GetCronSchedule() != "0 */12 * * *" || started.GetIdentity() != starter || started.GetTaskQueue().GetName() != scannerQueue || started.GetWorkflowType().GetName() != scannerWorkflow {
					t.Fatalf("unexpected task queue cron %v", started)
				}
				id := uuid.NewString()
				expired := scannerQueueFixture{name: "expired-cross", idle: 49, expiries: hours(-1, 3)}
				live := scannerQueueFixture{name: "live-cross", idle: 49, expiries: []int{0}, want: scannerQueueState{Exists: true, RangeID: 7, Tasks: []int64{1}}}
				seed(t, id, expired)
				seed(t, id, live)
				for _, test := range []struct{ queue, workflow, activity string }{
					{scannerQueue, "temporal-sys-history-scanner-workflow", "temporal-sys-history-scanner-scvg-activity"},
					{queue, scannerWorkflow, "temporal-sys-tq-scanner-scvg-activity"},
				} {
					run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "cross-" + uuid.NewString(), TaskQueue: test.queue}, test.workflow)
					must(t, err)
					wait, stop := context.WithTimeout(ctx, 45*time.Second)
					err = run.Get(wait, nil)
					stop()
					must(t, err)
					events, owners := readHistory(t, cli, ns, run.GetID())
					text := strings.Join(events, "\n")
					if len(owners) != 1 || !owners[owner] || strings.Count(text, test.activity) != 1 || !strings.Contains(text, "ActivityTaskStarted attempt 1\n") || !strings.Contains(text, test.queue) {
						t.Fatalf("unexpected cross registration %v %s", owners, text)
					}
					if test.queue == scannerQueue {
						expired.want = scannerQueueState{Exists: true, RangeID: 7, Tasks: []int64{1, 2, 3}}
					} else {
						expired.want = scannerQueueState{}
					}
					check(t, id, []scannerQueueFixture{expired, live})
					t.Logf("verified cross workflow=%s activity=%s queue=%s owner=%s", test.workflow, test.activity, test.queue, owner)
				}
				verify()
				must(t, c.StopService("worker"))
				return
			}
			scanStore(ctx, t, cli, ns, owner, false, nil, c)
			_, owners := history(t, cli, ns)
			if !owners[owner] || (scenario == "history-shutdown" && !owners["go"]) {
				t.Fatalf("missing workers %v", owners)
			}
			if scenario == "history-server" {
				verify()
				must(t, c.StopService("worker"))
			}
			state, err := cli.DescribeWorkflowExecution(ctx, cron, "")
			must(t, err)
			if state.WorkflowExecutionInfo.Execution.RunId != cronRun {
				t.Fatal("cron changed during handoff")
			}
		})
		return
	}
	if name := os.Getenv("SCENARIO"); strings.HasPrefix(name, "history-kill-") {
		t.Run(name, func(t *testing.T) {
			cli, ns := setup(t)
			side := strings.Split(name, "-")[3]
			scanStore(ctx, t, cli, ns, side, false, rustCommand(ns, "--history-store"), nil)
			events, owners := history(t, cli, ns)
			if !owners[side] || !strings.Contains(strings.Join(events, "\n"), "ActivityTaskStarted attempt 2") {
				t.Fatalf("missing recovery %v", events)
			}
		})
		return
	}
	if os.Getenv("SCENARIO") == "history-store" {
		t.Run("history-store", func(t *testing.T) {
			if side := os.Getenv("STAGING_SCANNER"); side != "" {
				if side != cluster.Go && side != cluster.Rust {
					t.Fatal("unknown scanner", side)
				}
				cli, ns := setup(t)
				scanStore(ctx, t, cli, ns, side, false, rustCommand(ns, "--history-store"), nil)
				_, owners := history(t, cli, ns)
				if !owners[side] {
					t.Fatalf("missing owner %s", side)
				}
				return
			}
			for _, resume := range []bool{false, true} {
				outcomes := map[string][]string{}
				for _, side := range sides {
					t.Run(fmt.Sprintf("%s-resume-%t", side, resume), func(t *testing.T) {
						cli, ns := setup(t)
						scanStore(ctx, t, cli, ns, side, resume, rustCommand(ns, "--history-store"), nil)
						events, owners := history(t, cli, ns)
						if !owners[side] {
							t.Fatalf("missing owner %s", side)
						}
						outcomes[side] = events
					})
				}
				same(t, outcomes)
			}
		})
		return
	}

	if os.Getenv("SCENARIO") == "history" {
		t.Run("history", func(t *testing.T) {
			outcomes := map[string][]string{}
			for _, side := range sides {
				t.Run(side, func(t *testing.T) {
					cli, ns := setup(t)
					extra := "orphan:other"
					for common.WorkflowIDToHistoryShard("ns", extra, 4) == common.WorkflowIDToHistoryShard("ns", "namespace", 4) {
						extra += "x"
					}
					fixture := &branchInventory{remaining: map[string]bool{}, pages: [][]string{{"live", "orphan:with:colon", "young", "invalid"}, {"closed", "namespace", "transient", "blocked", extra}}}
					for _, page := range fixture.pages {
						for _, id := range page {
							fixture.remaining[id] = true
						}
					}
					activityGo := side == cluster.Go
					w := scanner.HistoryWorkerForEval(cli, fixture, &branchLookup{}, activityGo)
					must(t, w.Start())
					defer w.Stop()
					mode := "--history-activity"
					if activityGo {
						mode = "--history-workflow"
					}
					cmd := rustCommand(ns, mode)
					data, err := json.Marshal(fixture.pages)
					must(t, err)
					cmd.Env = append(cmd.Env, "HISTORY_FIXTURE="+string(data))
					var output bytes.Buffer
					cmd.Stdout = &output
					must(t, cmd.Start())
					defer cmd.Process.Kill()
					run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "temporal-sys-history-scanner", TaskQueue: "temporal-sys-history-scanner-taskqueue-0"}, "temporal-sys-history-scanner-workflow")
					must(t, err)
					bounded, stop := context.WithTimeout(ctx, 90*time.Second)
					defer stop()
					must(t, run.Get(bounded, nil))
					must(t, cmd.Process.Signal(os.Interrupt))
					must(t, cmd.Wait())
					events, owners := history(t, cli, ns)
					if !owners[cluster.Go] || !owners[cluster.Rust] {
						t.Fatalf("missing handoff %v", owners)
					}
					fixture.mu.Lock()
					deletes := fixture.deletes
					var kept []string
					if activityGo {
						for id := range fixture.remaining {
							kept = append(kept, id)
						}
					}
					fixture.mu.Unlock()
					if !activityGo {
						for _, line := range strings.Split(output.String(), "\n") {
							if id, ok := strings.CutPrefix(line, "retained "); ok {
								kept = append(kept, id)
							}
							if strings.HasPrefix(line, "delete ") {
								deletes = append(deletes, line)
							}
						}
					}
					sort.Strings(kept)
					if !reflect.DeepEqual(kept, []string{"blocked", "closed", "invalid", "live", "transient", "young"}) {
						t.Fatalf("unexpected survivors %v", kept)
					}
					t.Logf("retained %v", kept)
					sort.Strings(deletes)
					var want []string
					for _, id := range []string{"orphan:with:colon", "namespace", "blocked", extra} {
						want = append(want, fmt.Sprintf("delete %d %s", common.WorkflowIDToHistoryShard("ns", id, 4), id))
					}
					sort.Strings(want)
					if !reflect.DeepEqual(deletes, want) {
						t.Fatalf("delete attempts %v want %v", deletes, want)
					}
					it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					for it.HasNext() {
						event, err := it.Next()
						must(t, err)
						if a := event.GetActivityTaskStartedEventAttributes(); a != nil && a.Identity != side {
							t.Fatalf("activity owner %s", a.Identity)
						}
						if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
							var counts struct {
								SuccessCount, ErrorCount, SkipCount, CurrentPage int
								NextPageToken                                    []byte
							}
							must(t, json.Unmarshal(a.Result.Payloads[0].Data, &counts))
							if counts.SuccessCount != 5 || counts.ErrorCount != 3 || counts.SkipCount != 1 || counts.CurrentPage != 2 || len(counts.NextPageToken) != 0 {
								t.Fatalf("unexpected progress %+v", counts)
							}
							t.Logf("%s progress %+v delete attempts %v", side, counts, deletes)
						}
					}
					outcomes[side] = events
				})
			}
			same(t, outcomes)
			t.Run("resume", func(t *testing.T) {
				cli, ns := setup(t)
				workflow := scanner.HistoryWorkerForEval(cli, nil, nil, false)
				must(t, workflow.Start())
				defer workflow.Stop()
				const queue = "temporal-sys-history-scanner-taskqueue-0"
				first := worker.New(cli, queue, worker.Options{Identity: "go-checkpoint", DisableWorkflowWorker: true})
				first.RegisterActivityWithOptions(func(ctx context.Context) error {
					// Six earlier orphans are already gone. Restarting at page one would count only three records.
					activity.RecordHeartbeat(ctx, scannerhistory.ScavengerHeartbeatDetails{SuccessCount: 7, CurrentPage: 1, NextPageToken: []byte{255, 1}})
					return errors.New("fixture handoff")
				}, activity.RegisterOptions{Name: "temporal-sys-history-scanner-scvg-activity"})
				must(t, first.Start())
				var stopFirst sync.Once
				defer stopFirst.Do(first.Stop)
				run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "temporal-sys-history-scanner", TaskQueue: queue}, "temporal-sys-history-scanner-workflow")
				must(t, err)
				eventually(t, "persisted Go checkpoint", 30*time.Second, func() bool {
					state, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
					must(t, err)
					for _, a := range state.PendingActivities {
						if a.Attempt == 2 && a.HeartbeatDetails != nil {
							return true
						}
					}
					return false
				})
				stopFirst.Do(first.Stop)
				cmd := rustCommand(ns, "--history-activity")
				cmd.Env = append(cmd.Env, `HISTORY_FIXTURE=[["live"],["orphan:with:colon","closed"]]`)
				var output bytes.Buffer
				cmd.Stdout = &output
				must(t, cmd.Start())
				defer cmd.Process.Kill()
				bounded, stop := context.WithTimeout(ctx, 60*time.Second)
				defer stop()
				must(t, run.Get(bounded, nil))
				must(t, cmd.Process.Signal(os.Interrupt))
				must(t, cmd.Wait())
				events, owners := history(t, cli, ns)
				if !owners[cluster.Rust] || !strings.Contains(strings.Join(events, "\n"), "ActivityTaskStarted attempt 2") {
					t.Fatalf("no Rust retry %v", events)
				}
				it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var counts scannerhistory.ScavengerHeartbeatDetails
				for it.HasNext() {
					event, err := it.Next()
					must(t, err)
					if a := event.GetActivityTaskCompletedEventAttributes(); a != nil {
						must(t, json.Unmarshal(a.Result.Payloads[0].Data, &counts))
					}
				}
				if counts.CurrentPage != 2 || counts.SuccessCount != 9 || counts.ErrorCount != 0 || counts.SkipCount != 0 || len(counts.NextPageToken) != 0 || !strings.Contains(output.String(), "retained live") || !strings.Contains(output.String(), "retained closed") || strings.Contains(output.String(), "retained orphan:") {
					t.Fatalf("bad resume %+v %s", counts, output.String())
				}
				t.Logf("Rust resumed Go checkpoint %+v %s", counts, output.String())
			})
		})
		return
	}

	t.Run("scan", func(t *testing.T) {
		outcomes := map[string][]string{}
		for _, side := range sides {
			t.Run(side, func(t *testing.T) {
				cli, namespace := setup(t)
				namespaceID, fixtures := uuid.NewString(), scannerFixtures()
				for _, f := range fixtures {
					seed(t, namespaceID, f)
				}
				w := startWorker(t, side, cli, namespace)
				finish(t, startWorkflow(t, cli))
				eventually(t, "the results of the scan", time.Minute, func() bool { return len(w.scans()) > 0 })
				w.stop()
				check(t, namespaceID, fixtures)
				events, _ := history(t, cli, namespace)
				outcomes[side] = append(events, w.scans()...)
			})
		}
		same(t, outcomes)
	})

	start := map[string]func(*testing.T, client.Client, string){
		cluster.Go: func(t *testing.T, cli client.Client, _ string) { must(t, scanner.StartForEval(ctx, cli)) },
		cluster.Rust: func(t *testing.T, _ client.Client, namespace string) {
			cmd := rustCommand(namespace, "--start")
			cmd.Stdout = os.Stdout
			must(t, cmd.Run())
		},
	}
	// Both servers start the workflow whenever they start, so each must accept what the other did.
	t.Run("start", func(t *testing.T) {
		outcomes := map[string][]string{}
		for i, side := range sides {
			t.Run(side, func(t *testing.T) {
				cli, namespace := setup(t)
				start[side](t, cli, namespace)
				first, err := cli.DescribeWorkflowExecution(ctx, scannerID, "")
				must(t, err)
				start[sides[1-i]](t, cli, namespace)
				start[side](t, cli, namespace)
				second, err := cli.DescribeWorkflowExecution(ctx, scannerID, "")
				must(t, err)
				runID := first.WorkflowExecutionInfo.Execution.RunId
				if got := second.WorkflowExecutionInfo.Execution.RunId; got != runID {
					t.Errorf("run %s was replaced by %s", runID, got)
				}
				event, err := cli.GetWorkflowHistory(ctx, scannerID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT).Next()
				must(t, err)
				a := event.GetWorkflowExecutionStartedEventAttributes()
				backoff := a.FirstWorkflowTaskBackoff.AsDuration()
				if next := event.EventTime.AsTime().Add(backoff); next.Hour()%12 != 0 || next.Minute() != 0 {
					t.Errorf("the first scan is at %s", next)
				}
				a.Identity, a.OriginalExecutionRunId, a.FirstExecutionRunId = "", "", ""
				a.FirstWorkflowTaskBackoff, a.WorkflowExecutionExpirationTime = nil, nil
				outcomes[side] = []string{scannerText(a)}
			})
		}
		same(t, outcomes)
	})

	driver := "pgx"
	dsn := fmt.Sprintf("postgres://%s:%s@%s/%s", os.Getenv("SQL_USER"), os.Getenv("SQL_PASSWORD"), address, os.Getenv("DBNAME"))
	lockQuery := "SELECT 1 FROM tasks WHERE task_id >= $1 FOR UPDATE"
	waits := "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE 'DELETE FROM tasks %'"
	if os.Getenv("SQL_PLUGIN") == "mysql8" {
		driver = "mysql"
		dsn = fmt.Sprintf("%s:%s@tcp(%s)/%s", os.Getenv("SQL_USER"), os.Getenv("SQL_PASSWORD"), address, os.Getenv("DBNAME"))
		lockQuery = "SELECT 1 FROM tasks WHERE task_id >= ? FOR UPDATE"
		waits = "SELECT count(*) FROM performance_schema.data_lock_waits w JOIN performance_schema.data_locks l ON w.REQUESTING_ENGINE_LOCK_ID=l.ENGINE_LOCK_ID WHERE l.OBJECT_SCHEMA=DATABASE() AND l.OBJECT_NAME='tasks' AND l.LOCK_MODE LIKE 'X%'"
	}
	db, err := dbsql.Open(driver, dsn)
	must(t, err)
	defer db.Close()
	// Three batches, the first of which waits for the test.
	interrupted := scannerQueueFixture{name: "interrupted", idle: 49, expiries: hours(-1, 48), firstID: lockedTasks}
	lock := func(t *testing.T) (release func()) {
		tx, err := db.BeginTx(ctx, &dbsql.TxOptions{Isolation: dbsql.LevelReadCommitted})
		must(t, err)
		_, err = tx.ExecContext(ctx, lockQuery, lockedTasks)
		must(t, err)
		var once sync.Once
		release = func() { once.Do(func() { must(t, tx.Rollback()) }) }
		t.Cleanup(release)
		return release
	}
	waitForDelete := func(t *testing.T) {
		eventually(t, "no delete waits for the lock", time.Minute, func() bool {
			var count int
			must(t, db.QueryRowContext(ctx, waits).Scan(&count))
			return count > 0
		})
	}

	if server {
		t.Run("server", func(t *testing.T) {
			cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
			must(t, err)
			defer cli.Close()
			_, err = cli.WorkflowService().RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
			must(t, err)
			identity := func() string {
				pid := c.PIDs()["worker"]
				actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
				must(t, err)
				want, err := os.Stat(os.Getenv("RUST_SERVER"))
				must(t, err)
				if !os.SameFile(actual, want) {
					t.Fatal("unexpected worker executable")
				}
				return fmt.Sprintf("temporal-system@rust-global-%d@%s", pid, ns)
			}
			var cron string
			eventually(t, "scanner cron startup", 2*time.Minute, func() bool {
				state, err := cli.DescribeWorkflowExecution(ctx, scannerID, "")
				if err != nil {
					return false
				}
				cron = state.WorkflowExecutionInfo.Execution.RunId
				return cron != ""
			})
			for _, mode := range []string{"shutdown", "crash"} {
				owner := identity()
				id := uuid.NewString()
				seed(t, id, interrupted)
				release := lock(t)
				run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "eval-scanner-" + mode, TaskQueue: scannerQueue}, scannerWorkflow)
				must(t, err)
				waitForDelete(t)
				var first time.Time
				eventually(t, "two scanner heartbeats during blocked delete", 8*time.Second, func() bool {
					state, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
					must(t, err)
					for _, a := range state.PendingActivities {
						if a.LastHeartbeatTime == nil || a.LastWorkerIdentity != owner || a.Attempt != 1 {
							continue
						}
						now := a.LastHeartbeatTime.AsTime()
						if first.IsZero() {
							first = now
						} else if now.After(first) {
							t.Logf("%s %s heartbeat gap %s", mode, owner, now.Sub(first))
							return true
						}
					}
					return false
				})
				start := time.Now()
				if mode == "crash" {
					must(t, c.CrashService("worker"))
				} else {
					must(t, c.StopService("worker"))
				}
				t.Logf("%s stopped in %s", mode, time.Since(start))
				release()
				must(t, c.StartService(ctx, "worker"))
				replacement := identity()
				if replacement == owner {
					t.Fatal("worker was not replaced")
				}
				finish(t, run)
				check(t, id, []scannerQueueFixture{interrupted})
				it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				recovered := false
				for it.HasNext() {
					e, err := it.Next()
					must(t, err)
					if a := e.GetActivityTaskScheduledEventAttributes(); a != nil && a.HeartbeatTimeout.AsDuration() != 5*time.Minute {
						t.Fatalf("unexpected heartbeat timeout %v", a.HeartbeatTimeout)
					}
					if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
						t.Logf("%s attempt %d by %s after %s, last failure %v", mode, a.Attempt, a.Identity, time.Since(start), a.LastFailure)
						recovered = a.Attempt == 2 && a.Identity == replacement && (mode != "crash" || a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType() == enumspb.TIMEOUT_TYPE_HEARTBEAT)
					}
				}
				if !recovered {
					t.Fatalf("%s did not recover on the replacement worker", mode)
				}
				state, err := cli.DescribeWorkflowExecution(ctx, scannerID, "")
				must(t, err)
				if state.WorkflowExecutionInfo.Execution.RunId != cron {
					t.Fatal("worker restart replaced scanner cron")
				}
			}
			must(t, c.StopService("worker"))
		})
		return
	}

	// A workflow can close before a blocked activity has observed cancellation.
	t.Run("cancel", func(t *testing.T) {
		outcomes := map[string][]string{}
		for _, side := range sides {
			t.Run(side, func(t *testing.T) {
				cli, namespace := setup(t)
				namespaceID := uuid.NewString()
				seed(t, namespaceID, interrupted)
				release := lock(t)
				w := startWorker(t, side, cli, namespace)
				run := startWorkflow(t, cli)
				waitForDelete(t)
				cancelAt := time.Now()
				must(t, cli.CancelWorkflow(ctx, scannerID, ""))
				if err := run.Get(ctx, nil); err == nil || !strings.Contains(err.Error(), "canceled") {
					t.Errorf("the workflow ended with %v", err)
				}
				closedAfter := time.Since(cancelAt)
				eventually(t, "the scan goes on", 2*time.Minute, func() bool { return len(w.scans()) > 0 })
				stoppedAfter := time.Since(cancelAt)
				t.Logf("%s cancellation to workflow close %s, to scanner stop %s", side, closedAfter, stoppedAfter)
				if side == cluster.Rust && stoppedAfter > 10*time.Second {
					t.Errorf("scanner still running after cancellation for %s", stoppedAfter)
				}
				release()
				time.Sleep(3 * time.Second)
				// The database may finish the delete that it had already begun, but there are no others.
				left := state(t, namespaceID, interrupted)
				if !left.Exists || len(left.Tasks) != 48 && len(left.Tasks) != 32 {
					t.Errorf("left: %+v", left)
				}
				t.Logf("%d of 48 tasks left", len(left.Tasks))
				w.stop()
				outcomes[side], _ = history(t, cli, namespace)
			})
		}
		same(t, outcomes)
	})

	for i, first := range sides {
		second := sides[1-i]
		for _, kind := range []string{"handoff", "kill"} {
			t.Run(kind+"-"+first+"-"+second, func(t *testing.T) {
				cli, namespace := setup(t)
				namespaceID, fixtures := uuid.NewString(), append(scannerFixtures(), interrupted)
				for _, f := range fixtures {
					seed(t, namespaceID, f)
				}
				release := lock(t)
				var stop func()
				if kind == "kill" {
					cmd := rustCommand(namespace)
					if first == cluster.Go {
						cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestScannerCrashWorker$", "-test.v")
						cmd.Env = append(os.Environ(), "SCANNER_CRASH_NAMESPACE="+namespace)
					}
					cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
					must(t, cmd.Start())
					var once sync.Once
					stop = func() {
						once.Do(func() {
							must(t, cmd.Process.Kill())
							err := cmd.Wait()
							var exit *exec.ExitError
							if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
								t.Fatalf("worker exit: %v", err)
							}
						})
					}
					t.Cleanup(stop)
				} else {
					stop = startWorker(t, first, cli, namespace).stop
				}
				run := startWorkflow(t, cli)
				waitForDelete(t)
				stopped := time.Now()
				stop()
				next := startWorker(t, second, cli, namespace)
				release()
				finish(t, run)
				t.Logf("the scan ended %s after the first worker stopped", time.Since(stopped).Round(time.Second))
				next.stop()
				check(t, namespaceID, fixtures)
				events, workers := history(t, cli, namespace)
				if kind == "kill" {
					it := cli.GetWorkflowHistory(ctx, scannerID, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					recovered := false
					for it.HasNext() {
						e, err := it.Next()
						must(t, err)
						if a := e.GetActivityTaskStartedEventAttributes(); a != nil && a.Attempt == 2 && a.Identity == second {
							recovered = a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType() == enumspb.TIMEOUT_TYPE_HEARTBEAT
						}
					}
					if !recovered {
						t.Fatal("replacement did not recover from heartbeat timeout on attempt two")
					}
				}
				if !workers[first] || !workers[second] {
					t.Errorf("only %v took part", workers)
				}
				if text := strings.Join(events, "\n"); !strings.Contains(text, "ActivityTaskStarted attempt 2") {
					t.Errorf("there was no second attempt:\n%s", text)
				}
			})
		}
	}

}
func orEmpty(p *commonpb.Payloads) *commonpb.Payloads {
	if p == nil {
		return &commonpb.Payloads{}
	}
	return p
}

// Only these three methods are reachable. Neither worker can open a real history store.
type branchInventory struct {
	persistence.ExecutionManager
	remaining map[string]bool
	pages     [][]string
	mu        sync.Mutex
	deletes   []string
}

func (b *branchInventory) GetAllHistoryTreeBranches(_ context.Context, r *persistence.GetAllHistoryTreeBranchesRequest) (*persistence.GetAllHistoryTreeBranchesResponse, error) {
	if r.PageSize != 100 {
		panic("unexpected page size")
	}
	response := &persistence.GetAllHistoryTreeBranchesResponse{}
	index := 0
	if len(r.NextPageToken) == 0 {
		response.NextPageToken = []byte{255, 1}
	} else if bytes.Equal(r.NextPageToken, []byte{255, 1}) {
		index = 1
	} else {
		panic("invalid page token")
	}
	for _, id := range b.pages[index] {
		age := 72 * time.Hour
		if id == "young" {
			age = time.Hour
		}
		info := "ns:" + id + ":run"
		if id == "invalid" {
			info = "malformed"
		}
		response.Branches = append(response.Branches, persistence.HistoryBranchDetail{Info: info, ForkTime: timestamppb.New(time.Now().Add(-age)), BranchInfo: &persistencespb.HistoryBranch{TreeId: "tree", BranchId: id}})
	}
	return response, nil
}

type branchLookup struct {
	historyservice.HistoryServiceClient
}

func (b *branchLookup) DescribeMutableState(_ context.Context, r *historyservice.DescribeMutableStateRequest, _ ...grpc.CallOption) (*historyservice.DescribeMutableStateResponse, error) {
	if r.NamespaceId != "ns" || r.Execution.RunId != "run" {
		panic("incorrect execution")
	}
	switch r.Execution.WorkflowId {
	case "live", "closed":
		return &historyservice.DescribeMutableStateResponse{}, nil
	case "namespace":
		return nil, serviceerror.NewNamespaceNotFound("ns")
	case "transient":
		return nil, serviceerror.NewUnavailable("transient")
	case "blocked":
		return nil, serviceerror.NewNotFound("gone")
	default:
		if strings.HasPrefix(r.Execution.WorkflowId, "orphan:") {
			return nil, serviceerror.NewNotFound("gone")
		}
		panic("unexpected lookup")
	}
}
func (b *branchInventory) DeleteHistoryBranch(_ context.Context, r *persistence.DeleteHistoryBranchRequest) error {
	branch, err := serialization.NewSerializer().HistoryBranchFromBlob(r.BranchToken)
	if err != nil || branch.TreeId != "tree" {
		panic("bad branch token")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.deletes = append(b.deletes, fmt.Sprintf("delete %d %s", r.ShardID, branch.BranchId))
	if branch.BranchId == "blocked" {
		return errors.New("blocked")
	}
	delete(b.remaining, branch.BranchId)
	return nil
}
