package main

import (
	"context"
	"encoding/hex"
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
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const ensureNS = "evals-reclaim-full"
const ensureCheck = "EnsureNoExecutionsAdvVisibilityActivity"

func ensureProbe(ctx workflow.Context, interval time.Duration) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: primitives.DeleteNamespaceActivityTQ, ActivityID: "check", StartToCloseTimeout: 15 * time.Second, HeartbeatTimeout: 8 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{InitialInterval: interval, BackoffCoefficient: 1, MaximumAttempts: 9},
	})
	return workflow.ExecuteActivity(ctx, ensureCheck, "11111111-1111-4111-8111-111111111111", ensureNS, 1).Get(ctx, nil)
}

func ensureRow(t *testing.T, ctx context.Context, run client.WorkflowRun) *persistence.ActivityInfo {
	t.Helper()
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "reclaim_reader", "-d", "temporal_ensure_eval", "-v", "wid="+run.GetID(), "-v", "rid="+run.GetRunID())
	cmd.Env = append(os.Environ(), "PGPASSWORD=reader", "PGOPTIONS=-c default_transaction_read_only=on")
	cmd.Stdin = strings.NewReader("SELECT encode(data,'hex') FROM activity_info_maps WHERE workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	if len(out) == 0 {
		return nil
	}
	b, err := hex.DecodeString(strings.TrimSpace(string(out)))
	require.NoError(t, err)
	var info persistence.ActivityInfo
	require.NoError(t, proto.Unmarshal(b, &info))
	return &info
}

func ensureFailure(t *testing.T, f *failure.Failure, terminal bool) []any {
	t.Helper()
	app := f.GetApplicationFailureInfo()
	require.NotNil(t, app)
	kind, message := "ExecutionsStillExist", "6 executions are still exist"
	if terminal {
		kind, message = "NoProgress", "no progress was made: 6 executions are still exist"
	}
	require.Equal(t, kind, app.Type)
	require.Equal(t, message, f.Message)
	require.Equal(t, terminal, app.NonRetryable)
	var n int
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(app.Details, &n))
	require.Equal(t, 6, n)
	return []any{kind, message, terminal, n}
}

func TestEnsureLiveRetry(t *testing.T) {
	for key, want := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_ensure_eval", "VISIBILITY_DBNAME": "temporal_visibility_ensure_eval"} {
		require.Equal(t, want, os.Getenv(key))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	env, err := serverEnvironment()
	require.NoError(t, err)
	original := cluster.Services
	cluster.Services = []string{"matching", "history", "frontend"}
	defer func() { cluster.Services = original }()
	dir := os.Getenv("RESULTS")
	history := os.Getenv("ENSURE_HISTORY")
	if history == "" {
		history = cluster.Go
	}
	require.Contains(t, []string{cluster.Go, cluster.Rust}, history)
	swap := os.Getenv("ENSURE_SWAP") == "1"
	interval := 2 * time.Second
	if swap {
		interval = 6 * time.Second
	}
	impl := map[string]string{"matching": cluster.Go, "history": history, "frontend": cluster.Go}
	c, err := cluster.Start(ctx, cluster.Config{Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}, Impl: impl, Env: env, LogDir: filepath.Join(dir, "cluster")})
	require.NoError(t, err)
	defer c.Kill()
	require.Len(t, c.PIDs(), 3)
	for svc, kind := range impl {
		path, err := verifiedExecutable(c.PIDs()[svc], kind)
		require.NoError(t, err)
		t.Logf("verified %s=%s pid=%d binary=%s", svc, kind, c.PIDs()[svc], path)
	}
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ensureNS})
	require.NoError(t, err)
	defer cli.Close()
	nonce := uuid.NewString()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ensureNS, Description: nonce, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	var nsID string
	require.Eventually(t, func() bool {
		d, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ensureNS})
		if err != nil || d.GetNamespaceInfo().GetDescription() != nonce {
			return false
		}
		nsID = d.NamespaceInfo.Id
		_, err = cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ensureNS})
		return err == nil
	}, 45*time.Second, time.Second)
	const queue = "evals-ensure-driver"
	driver := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(ensureProbe)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	for _, side := range []string{"go", "rust"} {
		t.Run(side, func(t *testing.T) {
			cmd := exec.CommandContext(ctx, os.Getenv("GO_PROBE"), "-test.v", "-test.run", "^TestEnsureLiveWorker$")
			if side == "rust" {
				cmd = exec.CommandContext(ctx, os.Getenv("RUST_PROBE"), "--ignored", "--exact", "visibility::sql::ensure::live_retry", "--nocapture")
			}
			cmd.Env = append(os.Environ(), "ENSURE_NS_ID="+nsID, "ENSURE_NONCE="+nonce)
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			require.NoError(t, cmd.Start())
			defer func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			}()
			run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "evals-" + side + "-" + uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: 90 * time.Second}, ensureProbe, interval)
			require.NoError(t, err)
			var rows [][]any
			var stamp time.Time
			var schedule int64
			var successor int
			for attempt := int32(2); attempt <= 8; attempt++ {
				var pending *ws.DescribeWorkflowExecutionResponse
				require.Eventually(t, func() bool {
					d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
					if err != nil || len(d.PendingActivities) != 1 {
						return false
					}
					pending = d
					return d.PendingActivities[0].Attempt == attempt && d.PendingActivities[0].State == enums.PENDING_ACTIVITY_STATE_SCHEDULED
				}, 25*time.Second, 100*time.Millisecond, "missing pending attempt %d", attempt)
				a := pending.PendingActivities[0]
				require.Equal(t, ensureCheck, a.ActivityType.Name)
				require.Equal(t, "ensure-"+side, a.LastWorkerIdentity)
				info := ensureRow(t, ctx, run)
				require.NotNil(t, info)
				require.Equal(t, attempt, info.Attempt)
				require.Equal(t, "check", info.ActivityId)
				if attempt == 2 {
					schedule = info.ScheduledEventId
				}
				require.Equal(t, schedule, info.ScheduledEventId)
				require.True(t, proto.Equal(a.HeartbeatDetails, info.LastHeartbeatDetails))
				require.True(t, proto.Equal(a.LastHeartbeatTime, info.LastHeartbeatUpdateTime))
				require.NotNil(t, a.LastHeartbeatTime)
				require.True(t, a.LastHeartbeatTime.AsTime().After(stamp))
				stamp = a.LastHeartbeatTime.AsTime()
				var count int
				require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(a.HeartbeatDetails, &count))
				require.Equal(t, 6, count)
				outcome := ensureFailure(t, info.RetryLastFailure, false)
				require.Equal(t, outcome, ensureFailure(t, a.LastFailure, false))
				rows = append(rows, []any{attempt, count, outcome})
				t.Logf("worker=%s persisted attempt=%d heartbeat=%d at=%s", side, attempt, count, stamp)
				if swap && attempt == 7 {
					before := c.PIDs()
					old := impl["history"]
					next := cluster.Rust
					if old == cluster.Rust {
						next = cluster.Go
					}
					_, err := verifiedExecutable(before["history"], old)
					require.NoError(t, err)
					require.NoError(t, c.StopService("history"))
					require.NotContains(t, c.PIDs(), "history")
					require.True(t, proto.Equal(info, ensureRow(t, ctx, run)), "activity changed during shutdown")
					require.NoError(t, c.StartStoppedHistory(ctx, next))
					after := c.PIDs()
					successor = after["history"]
					require.NotEqual(t, before["history"], successor)
					path, err := verifiedExecutable(successor, next)
					require.NoError(t, err)
					for _, peer := range []string{"matching", "frontend"} {
						require.Equal(t, before[peer], after[peer])
					}
					t.Logf("verified replacement worker=%s history=%s->%s old=%d successor=%d binary=%s", side, old, next, before["history"], successor, path)
				}
			}
			var app *temporal.ApplicationError
			require.ErrorAs(t, run.Get(ctx, nil), &app)
			require.Equal(t, "NoProgress", app.Type())
			require.True(t, app.NonRetryable())
			it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var started int64
			var scheduled, starts, failed int
			for it.HasNext() {
				e, err := it.Next()
				require.NoError(t, err)
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					scheduled++
					require.Equal(t, schedule, e.EventId)
					require.Equal(t, ensureCheck, a.ActivityType.Name)
					require.Equal(t, primitives.DeleteNamespaceActivityTQ, a.TaskQueue.Name)
				}
				if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
					starts++
					started = e.EventId
					require.EqualValues(t, 8, a.Attempt)
					require.Equal(t, "ensure-"+side, a.Identity)
					require.Equal(t, schedule, a.ScheduledEventId)
				}
				if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
					failed++
					require.Equal(t, schedule, a.ScheduledEventId)
					require.Equal(t, started, a.StartedEventId)
					require.Equal(t, enums.RETRY_STATE_NON_RETRYABLE_FAILURE, a.RetryState)
					rows = append(rows, []any{"terminal", 8, ensureFailure(t, a.Failure, true)})
				}
			}
			require.Equal(t, []int{1, 1, 1}, []int{scheduled, starts, failed})
			d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
			require.NoError(t, err)
			require.Empty(t, d.PendingActivities)
			require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_FAILED, d.WorkflowExecutionInfo.Status)
			require.Nil(t, ensureRow(t, ctx, run))
			if swap {
				require.Positive(t, successor)
				require.Equal(t, successor, c.PIDs()["history"])
				_, err := verifiedExecutable(successor, impl["history"])
				require.NoError(t, err)
				t.Logf("verified terminal worker=%s successor=%d pending=0 SQL=0", side, successor)
			}
			require.NoError(t, os.WriteFile(filepath.Join(dir, "stop-live-"+side), []byte("stop"), 0600))
			require.NoError(t, cmd.Wait())
			data, err := json.Marshal(rows)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%s.json", side)), data, 0600))
		})
	}
}
