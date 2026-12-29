package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Match the pinned service resolver's 100 address replicas for LookupN(id, 1).
func scannerRingOwner(id string, addresses []string) int {
	best := -1
	var nearest uint32
	for i, addr := range addresses {
		for replica := 0; replica < 100; replica++ {
			distance := farm.Fingerprint32([]byte(addr+strconv.Itoa(replica))) - farm.Fingerprint32([]byte(id))
			if best < 0 || distance < nearest {
				best, nearest = i, distance
			}
		}
	}
	return best
}

func TestScannerHosts(t *testing.T) {
	exerciseScannerHosts(t, nil)
}

// The SQL overlay can hold a real activity across Worker shutdown.
type scannerInterruption func(context.Context, client.Client, string) (checkBlocked func(), recoverRun func(string))

func exerciseScannerHosts(t *testing.T, interrupt scannerInterruption) {
	mode := os.Getenv("SCANNER_HOSTS")
	if mode == "" {
		t.Skip("disposable SQL scanner comparison")
	}
	require.Contains(t, []string{"go", "rust", "ring", "go-rust", "rust-go"}, mode)
	mixed := mode == "go-rust" || mode == "rust-go"
	if mixed {
		require.NotNil(t, interrupt)
	}
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "postgres12", os.Getenv("SQL_PLUGIN"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "5432", os.Getenv("SQL_PORT"))
	require.Equal(t, "temporal_scanner_eval", os.Getenv("DBNAME"))
	require.Equal(t, "temporal_scanner_eval_visibility", os.Getenv("VISIBILITY_DBNAME"))
	timeout := 6 * time.Minute
	if interrupt != nil {
		timeout = 11 * time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	env, err := serverEnvironment()
	require.NoError(t, err)
	ns, kind := "temporal-system", cluster.Go
	if mode != "go" {
		ns, kind = "evals-scanners-"+uuid.NewString(), cluster.Rust
		env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_HISTORY_SCANNER_EVAL=1", "TEMPORAL_WORKER_SCANNER_EVAL=1")
		if mode == "rust" || mixed {
			env = append(env, "TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL=1")
		}
	}
	dir := filepath.Join(os.Getenv("SCANNER_RESULTS"), mode)
	require.NoError(t, os.MkdirAll(dir, 0700))
	bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	workers := []string{kind, kind}
	if mixed {
		bins["scoped"] = os.Getenv("SCOPED_GO_SERVER")
		require.NotEmpty(t, bins["scoped"])
		if mode == "go-rust" {
			workers[0] = "scoped"
		} else {
			workers[1] = "scoped"
		}
	}
	impl := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": kind}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: dir, Binaries: bins})
	require.NoError(t, err)
	defer c.Kill()
	initial := c.PIDs()
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	addresses := []string{"127.0.0.1:7239", "127.0.0.1:7249"}
	members := func(want ...string) {
		t.Helper()
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			r, err := admin.NewAdminServiceClient(conn).DescribeCluster(ctx, &admin.DescribeClusterRequest{})
			require.NoError(check, err)
			var got []string
			for _, ring := range r.GetMembershipInfo().GetRings() {
				if ring.Role == "worker" {
					for _, m := range ring.Members {
						got = append(got, m.Identity)
					}
				}
			}
			require.ElementsMatch(check, want, got)
		}, time.Minute, 250*time.Millisecond)
		t.Logf("membership %v", want)
	}
	log, err := os.Create(filepath.Join(dir, "second.log"))
	require.NoError(t, err)
	defer log.Close()
	cmd := exec.CommandContext(ctx, bins[workers[1]], "--allow-no-auth", "start", "--service", "worker")
	cmd.Stdout, cmd.Stderr = log, log
	cmd.Env = append(env, "WORKER_GRPC_PORT=7249", "WORKER_MEMBERSHIP_PORT=6949")
	startSecond := func() {
		require.NoError(t, cmd.Start())
		members(addresses...)
	}
	defer func() {
		if cmd.Process != nil && cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	pids := []int{initial["worker"], 0}
	if mode == "ring" {
		startSecond()
		pids[1] = cmd.Process.Pid
	}
	owners := make([]string, 2)
	for i, pid := range pids {
		owners[i] = "temporal-system@" + addresses[i]
		if mode == "ring" {
			owners[i] = fmt.Sprintf("temporal-system@rust-global-%d@%s", pid, ns)
		}
	}
	svc := cli.WorkflowService()
	leaving := 0
	if kind == cluster.Rust {
		// Go SDK workers require the namespace at startup. Stop the bootstrap
		// Worker before registering it so it cannot take the first scan.
		if mode == "go-rust" {
			require.NoError(t, c.StopService("worker"))
			members()
		}
		_, err = svc.RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
		require.NoError(t, err)
		if mode == "go-rust" {
			impl["worker"] = workers[0]
			require.NoError(t, c.StartService(ctx, "worker"))
			pids[0] = c.PIDs()["worker"]
			require.NotEqual(t, initial["worker"], pids[0])
		}
		if mode == "ring" {
			desc, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
			require.NoError(t, err)
			id := desc.GetNamespaceInfo().GetId()
			require.NotEmpty(t, id)
			leaving = scannerRingOwner(id, addresses)
			t.Logf("namespace ID=%s predicted owner=%s", id, owners[leaving])
		}
	}
	remaining := 1 - leaving
	scans := []string{"temporal-sys-tq-scanner", "temporal-sys-history-scanner"}
	pollers := func(after bool) {
		t.Helper()
		for _, scan := range scans {
			for _, typ := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
				req := &ws.DescribeTaskQueueRequest{Namespace: ns, TaskQueue: &taskqueue.TaskQueue{Name: scan + "-taskqueue-0"}, TaskQueueType: typ}
				require.EventuallyWithT(t, func(check *assert.CollectT) {
					r, err := svc.DescribeTaskQueue(ctx, req)
					require.NoError(check, err)
					var ids []string
					for _, p := range r.Pollers {
						ids = append(ids, p.Identity)
					}
					if after {
						require.Subset(check, owners, ids)
						require.Contains(check, ids, owners[remaining])
					} else if mode == "ring" {
						require.Equal(check, []string{owners[leaving]}, ids)
					} else {
						require.ElementsMatch(check, owners, ids)
					}
				}, time.Minute, 250*time.Millisecond)
				r, err := svc.DescribeTaskQueue(ctx, req)
				require.NoError(t, err)
				t.Logf("after=%v queue=%s type=%s pollers=%v", after, scan, typ, r.Pollers)
				if kind == cluster.Rust {
					req.Namespace = "temporal-system"
					r, err := svc.DescribeTaskQueue(ctx, req)
					require.NoError(t, err)
					require.Empty(t, r.Pollers)
				}
			}
		}
	}
	cron := func(id string) string {
		var run string
		require.Eventually(t, func() bool {
			d, err := cli.DescribeWorkflowExecution(ctx, id, "")
			if err != nil {
				return false
			}
			run = d.GetWorkflowExecutionInfo().GetExecution().GetRunId()
			return run != ""
		}, time.Minute, 250*time.Millisecond)
		return run
	}
	probe := func(scan, phase, owner string) {
		t.Helper()
		wait, stop := context.WithTimeout(ctx, time.Minute)
		defer stop()
		run, err := cli.ExecuteWorkflow(wait, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: scan + "-taskqueue-0"}, scan+"-workflow")
		require.NoError(t, err)
		err = run.Get(wait, nil)
		if kind == cluster.Go && scan == "temporal-sys-tq-scanner" && wait.Err() == context.DeadlineExceeded && err != nil {
			// Go can wait a minute for the executor and another heartbeat
			// interval. Keep the timing miss visible and follow the same run.
			t.Logf("60s completion deadline missed phase=%s run=%s error=%v", phase, run.GetRunID(), err)
			extra, done := context.WithTimeout(ctx, 35*time.Second)
			defer done()
			err = cli.GetWorkflow(extra, run.GetID(), run.GetRunID()).Get(extra, nil)
		}
		require.NoError(t, err)
		wait, finish := context.WithTimeout(ctx, 10*time.Second)
		defer finish()
		it := cli.GetWorkflowHistory(wait, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var workflows, activities, completed int
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
			require.Nil(t, e.GetWorkflowTaskTimedOutEventAttributes())
			if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
				require.Equal(t, owner, a.Identity)
				workflows++
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				require.Equal(t, owner, a.Identity)
				require.EqualValues(t, 1, a.Attempt)
				activities++
			}
			if e.GetActivityTaskCompletedEventAttributes() != nil {
				completed++
			}
		}
		require.Positive(t, workflows)
		require.Equal(t, 1, activities)
		require.Equal(t, 1, completed)
		t.Logf("verified %s %s run=%s owner=%s", phase, scan, run.GetRunID(), owner)
	}
	runs := map[string]string{}
	var checkBlocked func()
	var recoverRun func(string)
	if mode != "ring" {
		members(addresses[0])
		_, err = verifyBinary(pids[0], bins[workers[0]])
		require.NoError(t, err)
		for _, scan := range scans {
			runs[scan] = cron(scan)
			if interrupt == nil {
				probe(scan, "first", owners[0])
			}
		}
		if interrupt != nil {
			checkBlocked, recoverRun = interrupt(ctx, cli, owners[0])
		}
		startSecond()
		pids[1] = cmd.Process.Pid
	}
	require.NotEqual(t, pids[0], pids[1])
	for i, pid := range pids {
		path, err := verifyBinary(pid, bins[workers[i]])
		require.NoError(t, err)
		t.Logf("pid=%d exe=%s address=%s identity=%s", pid, path, addresses[i], owners[i])
	}
	pollers(false)
	for _, scan := range scans {
		if mode == "ring" {
			runs[scan] = cron(scan)
			if interrupt == nil {
				probe(scan, "elected", owners[leaving])
			}
		} else {
			require.Equal(t, runs[scan], cron(scan))
		}
	}
	if interrupt != nil {
		if mode == "ring" {
			checkBlocked, recoverRun = interrupt(ctx, cli, owners[leaving])
		}
		checkBlocked()
	}
	if leaving == 0 {
		require.NoError(t, c.StopService("worker"))
	} else {
		require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
		require.NoError(t, cmd.Wait())
	}
	members(addresses[remaining])
	_, err = verifyBinary(pids[remaining], bins[workers[remaining]])
	require.NoError(t, err)
	if recoverRun != nil {
		recoverRun(owners[remaining])
	}
	pollers(true)
	for _, scan := range scans {
		if interrupt == nil || scan != scans[0] {
			probe(scan, "survivor", owners[remaining])
		}
		require.Equal(t, runs[scan], cron(scan))
		t.Logf("unchanged cron %s %s", scan, runs[scan])
	}
	for _, role := range []string{"frontend", "history", "matching"} {
		require.Equal(t, initial[role], c.PIDs()[role])
	}
}
