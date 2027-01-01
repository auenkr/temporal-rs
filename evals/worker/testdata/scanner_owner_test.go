package main

import (
	"context"
	"fmt"
	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	scan "go.temporal.io/server/service/worker/scanner/history"
	"google.golang.org/protobuf/types/known/durationpb"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func scanOwnerDriver(ctx workflow.Context) (scan.ScavengerHeartbeatDetails, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: "temporal-sys-history-scanner-taskqueue-0", HeartbeatTimeout: 10 * time.Second, StartToCloseTimeout: 45 * time.Second, RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 2}})
	var result scan.ScavengerHeartbeatDetails
	err := workflow.ExecuteActivity(ctx, "temporal-sys-history-scanner-scvg-activity").Get(ctx, &result)
	return result, err
}

func TestIsolatedScannerOwners(t *testing.T) {
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "SQL_HOST": "127.0.0.1", "SQL_PORT": "5432", "DBNAME": "temporal_scanner_eval", "VISIBILITY_DBNAME": "temporal_scanner_eval_visibility"} {
		require.Equal(t, v, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	dir := os.Getenv("RETENTION_DIR")
	require.NotEmpty(t, dir)
	env, err := serverEnvironment()
	require.NoError(t, err)
	original := cluster.Services
	cluster.Services = []string{"matching", "history", "frontend"}
	defer func() { cluster.Services = original }()
	c, err := cluster.Start(ctx, cluster.Config{Impl: map[string]string{"frontend": "go", "matching": "go", "history": "go"}, Env: env, Binaries: map[string]string{"go": os.Getenv("GO_SERVER")}, LogDir: dir})
	require.NoError(t, err)
	defer c.Kill()
	ns := "evals-scanner-resume-" + uuid.NewString()
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, e := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns})
		return e == nil
	}, 45*time.Second, 200*time.Millisecond)
	const driverQueue = "isolated-scan-driver"
	driver := worker.New(cli, driverQueue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(scanOwnerDriver)
	require.NoError(t, driver.Start())
	defer driver.Stop()
    if os.Getenv("SCANNER_CLEANUP")=="1" {
        exerciseCleanup(t,ctx,cli,ns,driverQueue)
        return
    }
	for _, tc := range []struct {
		from, to, phase string
		start           int
	}{{"go", "rust", "open", 0}, {"go", "rust", "closed", 200}, {"rust", "go", "closed", 200}} {
		t.Run(tc.from+"-"+tc.phase, func(t *testing.T) {
			done := filepath.Join(dir, uuid.NewString()+".done")
			launch := func(kind, role string, start int) *exec.Cmd {
				cmd := exec.CommandContext(ctx, os.Getenv("GO_SCANNER"), "-test.v", "-test.run", "^TestScavengerTestSuite$/^TestLiveScannerOwner$")
				if kind == "rust" {
					cmd = exec.CommandContext(ctx, os.Getenv("RUST_SCANNER"), "--ignored", "--exact", "global::isolation::scanner_age::transient_handoff", "--nocapture")
				}
				cmd.Env = append(os.Environ(), "SCANNER_HANDOFF_NAMESPACE="+ns, "SCANNER_ROLE="+role, "SCANNER_PHASE="+tc.phase, "SCANNER_DONE="+done, fmt.Sprintf("SCANNER_START=%d", start))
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
			sender := launch(tc.from, "sender", 0)
			r, e := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: driverQueue, WorkflowExecutionTimeout: 90 * time.Second}, scanOwnerDriver)
			require.NoError(t, e)
			var saved scan.ScavengerHeartbeatDetails
			want := 199
			if tc.phase == "open" {
				want = 198
			}
			require.Eventually(t, func() bool {
				d, e := cli.DescribeWorkflowExecution(ctx, r.GetID(), r.GetRunID())
				if e != nil || len(d.PendingActivities) != 1 {
					return false
				}
				a := d.PendingActivities[0]
				var h scan.ScavengerHeartbeatDetails
				if a.Attempt != 1 || a.LastWorkerIdentity != "scanner-"+tc.from || converter.GetDefaultDataConverter().FromPayloads(a.HeartbeatDetails, &h) != nil {
					return false
				}
				saved = h
				return h.CurrentPage == 2 && h.SuccessCount == want && h.ErrorCount == 1 && string(h.NextPageToken) == string([]byte{2})
			}, 30*time.Second, 100*time.Millisecond, "durable scanner checkpoint")
			// Interrupt only the synthetic sender. Reap it before opening another poller.
			require.NoError(t, sender.Process.Kill())
			require.Error(t, sender.Wait())
			require.True(t, sender.ProcessState.Exited() || sender.ProcessState.ExitCode() == -1)
			receiver := launch(tc.to, "receiver", tc.start)
			var got scan.ScavengerHeartbeatDetails
			require.NoError(t, r.Get(ctx, &got))
			expected := scan.ScavengerHeartbeatDetails{CurrentPage: 3, SuccessCount: 200, ErrorCount: 1}
			if tc.start == 0 {
				expected.SuccessCount = 201
				expected.ErrorCount = 0
			}
			require.Equal(t, expected, got)
			require.NoError(t, os.WriteFile(done, nil, 0600))
			require.NoError(t, receiver.Wait())
			it := cli.GetWorkflowHistory(ctx, r.GetID(), r.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var schedule, started, complete int64
			for it.HasNext() {
				ev, e := it.Next()
				require.NoError(t, e)
				if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
					require.Zero(t, schedule)
					schedule = ev.EventId
					require.Equal(t, "temporal-sys-history-scanner-scvg-activity", a.ActivityType.Name)
				}
				if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Zero(t, started)
					started = ev.EventId
					require.Positive(t, schedule)
					require.Equal(t, schedule, a.ScheduledEventId)
					require.EqualValues(t, 2, a.Attempt)
					require.Equal(t, "scanner-"+tc.to, a.Identity)
					require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, a.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
				}
				if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
					require.Zero(t, complete)
					complete = ev.EventId
					require.Positive(t, started)
					require.Equal(t, started, a.StartedEventId)
					require.Equal(t, schedule, a.ScheduledEventId)
				}
			}
			require.Positive(t, complete)
			t.Logf("recovered run=%s from=%s pid=%d to=%s pid=%d saved=%+v final=%+v", r.GetRunID(), tc.from, sender.Process.Pid, tc.to, receiver.Process.Pid, saved, got)
		})
	}
}
