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
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const waitNS = "evals-migration-wait"

func waitProbe(ctx workflow.Context, q, name string) error {
	return waitAttempt(ctx, q, name, 1, 15*time.Second)
}
func waitAttempt(ctx workflow.Context, q, name string, attempts int32, heartbeat time.Duration) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: q, ActivityID: "wait", WaitForCancellation: true, StartToCloseTimeout: 30 * time.Second, HeartbeatTimeout: heartbeat, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: attempts}})
	return workflow.ExecuteActivity(ctx, name, map[string]any{"Namespace": waitNS, "RemoteCluster": "remote", "ShardCount": 1, "WaitForTaskIds": map[string]int64{"1": 7}, "AllowedLagging": 9, "AllowedLaggingTasks": 2}).Get(ctx, nil)
}
func waitRow(t *testing.T, ctx context.Context, run client.WorkflowRun) *persistence.ActivityInfo {
	t.Helper()
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "wait_reader", "-d", os.Getenv("DBNAME"), "-v", "wid="+run.GetID(), "-v", "rid="+run.GetRunID())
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

func TestWaitHeartbeat(t *testing.T) {
	for key, want := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_wait_" + os.Getenv("HISTORY_KIND"), "VISIBILITY_DBNAME": "temporal_visibility_wait_" + os.Getenv("HISTORY_KIND")} {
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
	history := os.Getenv("HISTORY_KIND")
	if history == "" {
		history = cluster.Go
	}
	require.Contains(t, []string{cluster.Go, cluster.Rust}, history)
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
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: waitNS})
	require.NoError(t, err)
	defer cli.Close()
	nonce := uuid.NewString()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: waitNS, Description: nonce, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	var nsID string
	require.Eventually(t, func() bool {
		d, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: waitNS})
		if err != nil || d.GetNamespaceInfo().GetDescription() != nonce {
			return false
		}
		nsID = d.NamespaceInfo.Id
		_, err = cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: waitNS})
		return err == nil
	}, 45*time.Second, time.Second)
	const queue = "evals-wait-driver"
	driver := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(waitProbe)
	driver.RegisterWorkflow(waitAttempt)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	for _, side := range []string{"go", "rust"} {
		t.Run(side, func(t *testing.T) {
			cmd := exec.CommandContext(ctx, os.Getenv("GO_PROBE"), "-test.v", "-test.run", "^TestWaitHeartbeatWorker$")
			if side == "rust" {
				cmd = exec.CommandContext(ctx, os.Getenv("RUST_PROBE"), "--ignored", "--exact", "global::migration::wait_replication::tests::heartbeat::transport", "--nocapture")
			}
			cmd.Env = append(os.Environ(), "WAIT_NS_ID="+nsID, "WAIT_NONCE="+nonce)
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			require.NoError(t, cmd.Start())
			defer func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			}()

			var rows [][]any
			for i, route := range [][2]string{{primitives.DefaultWorkerTaskQueue, "WaitReplication"}, {primitives.DefaultWorkerTaskQueue, "ShardedWaitReplication"}, {primitives.MigrationActivityTQ, "WaitReplication"}, {primitives.MigrationShardedActivityTQ, "ShardedWaitReplication"}} {
				q, name := route[0], route[1]
				gate := filepath.Join(dir, fmt.Sprintf("release-%s-%d", side, i))
				require.NoFileExists(t, gate)
				run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "evals-wait-" + side + "-" + uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: 45 * time.Second}, waitProbe, q, name)
				require.NoError(t, err)
				var schedule int64
				require.Eventually(t, func() bool {
					d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
					if err != nil || len(d.PendingActivities) != 1 {
						return false
					}
					a := d.PendingActivities[0]
					if a.LastHeartbeatTime == nil || a.LastStartedTime == nil || !a.LastHeartbeatTime.AsTime().After(a.LastStartedTime.AsTime()) {
						return false
					}
					return a.State == enums.PENDING_ACTIVITY_STATE_STARTED && a.Attempt == 1 && a.ActivityType.Name == name && a.LastWorkerIdentity == "wait-"+side
				}, 12*time.Second, 100*time.Millisecond, "missing live heartbeat for %s %s", side, name)
				d, err := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				require.NoError(t, err)
				require.Len(t, d.PendingActivities, 1)
				a := d.PendingActivities[0]
				info := waitRow(t, ctx, run)
				require.NotNil(t, info)
				require.Equal(t, "wait", info.ActivityId)
				require.EqualValues(t, 1, info.Attempt)
				require.NotNil(t, info.LastHeartbeatUpdateTime)
				require.True(t, proto.Equal(a.LastHeartbeatTime, info.LastHeartbeatUpdateTime))
				require.Empty(t, a.HeartbeatDetails.GetPayloads())
				require.Empty(t, info.LastHeartbeatDetails.GetPayloads())
				schedule = info.ScheduledEventId
				t.Logf("history=%s worker=%s queue=%s name=%s live heartbeat=%s started=%s simulated ack=7 releasing 10", history, side, q, name, a.LastHeartbeatTime.AsTime(), a.LastStartedTime.AsTime())
				require.NoError(t, os.WriteFile(gate, []byte("ready"), 0600))
				require.NoError(t, run.Get(ctx, nil))
				it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var started int64
				var scheduled, starts, completed int
				for it.HasNext() {
					e, err := it.Next()
					require.NoError(t, err)
					if x := e.GetActivityTaskScheduledEventAttributes(); x != nil {
						scheduled++
						require.Equal(t, schedule, e.EventId)
						require.Equal(t, name, x.ActivityType.Name)
						require.Equal(t, q, x.TaskQueue.Name)
					}
					if x := e.GetActivityTaskStartedEventAttributes(); x != nil {
						starts++
						started = e.EventId
						require.EqualValues(t, 1, x.Attempt)
						require.Equal(t, "wait-"+side, x.Identity)
						require.Equal(t, schedule, x.ScheduledEventId)
					}
					if x := e.GetActivityTaskCompletedEventAttributes(); x != nil {
						completed++
						require.Equal(t, schedule, x.ScheduledEventId)
						require.Equal(t, started, x.StartedEventId)
					}
				}
				require.Equal(t, []int{1, 1, 1}, []int{scheduled, starts, completed})
				d, err = cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
				require.NoError(t, err)
				require.Empty(t, d.PendingActivities)
				require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, d.WorkflowExecutionInfo.Status)
				require.Nil(t, waitRow(t, ctx, run))
				rows = append(rows, []any{q, name, a.Attempt, len(a.HeartbeatDetails.GetPayloads()), scheduled, starts, completed})
			}
			require.NoError(t, os.WriteFile(filepath.Join(dir, "stop-live-"+side), []byte("stop"), 0600))
			require.NoError(t, cmd.Wait())
			data, err := json.Marshal(rows)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%s.json", side)), data, 0600))
		})
		if t.Failed() {
			t.FailNow()
		}
	}
	waitTransitions(t, ctx, cli, queue, nsID, nonce)
}

func waitTransitions(t *testing.T, ctx context.Context, cli client.Client, queue, nsID, nonce string) {
	for _, pair := range [][2]string{{"go", "rust"}, {"rust", "go"}} {
		for _, phase := range []string{"timeout", "cancel", "sender"} {
			if !t.Run(pair[0]+"-"+phase, func(t *testing.T) {
				dir := t.TempDir()
				launch := func(side, role string) *exec.Cmd {
					cmd := exec.CommandContext(ctx, os.Getenv("GO_PROBE"), "-test.v", "-test.run", "^TestWaitHeartbeatWorker$")
					if side == "rust" {
						cmd = exec.CommandContext(ctx, os.Getenv("RUST_PROBE"), "--ignored", "--exact", "global::migration::wait_replication::tests::heartbeat::transport", "--nocapture")
					}
					cmd.Env = append(os.Environ(), "RESULTS="+dir, "WAIT_PHASE="+role, "WAIT_NS_ID="+nsID, "WAIT_NONCE="+nonce)
					cmd.Stdout = os.Stdout
					cmd.Stderr = os.Stderr
					require.NoError(t, cmd.Start())
					t.Cleanup(func() {
						if cmd.ProcessState == nil {
							_ = cmd.Process.Kill()
							_ = cmd.Wait()
						}
					})
					return cmd
				}
				kill := func(cmd *exec.Cmd) {
					require.NoError(t, cmd.Process.Kill())
					require.Error(t, cmd.Wait())
					require.Equal(t, -1, cmd.ProcessState.ExitCode())
				}
				stop := func(cmd *exec.Cmd, side string) {
					require.NoError(t, os.WriteFile(filepath.Join(dir, "stop-live-"+side), nil, 0600))
					require.NoError(t, cmd.Wait())
				}
				owner := launch(pair[0], phase)
				attempts := int32(1)
				if phase == "sender" {
					attempts = 2
				}
				q, name := primitives.MigrationActivityTQ, "WaitReplication"
				if pair[0] == "rust" {
					q, name = primitives.MigrationShardedActivityTQ, "ShardedWaitReplication"
				}
				run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "evals-wait-" + uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: 40 * time.Second}, waitAttempt, q, name, attempts, 4*time.Second)
				require.NoError(t, err)
				require.Eventually(t, func() bool {
					d, e := cli.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
					if e != nil || len(d.PendingActivities) != 1 {
						return false
					}
					a := d.PendingActivities[0]
					return a.Attempt == 1 && a.LastWorkerIdentity == "wait-"+pair[0] && a.LastHeartbeatTime != nil && a.LastStartedTime != nil && a.LastHeartbeatTime.AsTime().After(a.LastStartedTime.AsTime())
				}, 12*time.Second, 100*time.Millisecond)
				row := waitRow(t, ctx, run)
				require.NotNil(t, row)
				require.NotNil(t, row.LastHeartbeatUpdateTime)
				require.Empty(t, row.LastHeartbeatDetails.GetPayloads())
				switch phase {
				case "cancel":
					require.NoError(t, cli.CancelWorkflow(ctx, run.GetID(), run.GetRunID()))
					require.True(t, temporal.IsCanceledError(run.Get(ctx, nil)))
					stop(owner, pair[0])
				case "timeout":
					require.Error(t, run.Get(ctx, nil))
					kill(owner)
				case "sender":
					kill(owner)
					next := launch(pair[1], "receiver")
					require.NoError(t, run.Get(ctx, nil))
					stop(next, pair[1])
				}
				it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var started int64
				var terminal int
				for it.HasNext() {
					e, err := it.Next()
					require.NoError(t, err)
					if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
						require.Zero(t, started)
						started = e.EventId
						require.Equal(t, row.ScheduledEventId, a.ScheduledEventId)
						require.Equal(t, attempts, a.Attempt)
						require.Equal(t, "wait-"+pair[attempts-1], a.Identity)
						if attempts == 2 {
							require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType())
						}
					}
					if a := e.GetActivityTaskTimedOutEventAttributes(); a != nil {
						require.Equal(t, "timeout", phase)
						require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, a.Failure.GetTimeoutFailureInfo().GetTimeoutType())
						require.Equal(t, started, a.StartedEventId)
						terminal++
					}
					if a := e.GetActivityTaskCanceledEventAttributes(); a != nil {
						require.Equal(t, "cancel", phase)
						require.Equal(t, started, a.StartedEventId)
						terminal++
					}
					if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
						require.Equal(t, "sender", phase)
						require.Equal(t, started, a.StartedEventId)
						terminal++
					}
				}
				require.Positive(t, started)
				require.Equal(t, 1, terminal)
				require.Nil(t, waitRow(t, ctx, run))
				t.Logf("wait transition=%s sender=%s final=%s attempt=%d", phase, pair[0], pair[attempts-1], attempts)
			}) {
				t.FailNow()
			}
		}
	}
}
