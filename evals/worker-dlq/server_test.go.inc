package temporaltest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/worker/dlq"
	"go.temporal.io/server/temporaltest"
	"google.golang.org/protobuf/proto"
)

func TestDLQServer(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	ts := temporaltest.NewServer(temporaltest.WithT(t), temporaltest.WithBaseClientOptions(client.Options{DataConverter: sdk.PreferProtoDataConverter}))
	cli := ts.GetDefaultClient()
	ns := ts.GetDefaultNamespace()
	results := os.Getenv("QUEUE_RESULTS")
	rust, err := os.ReadFile(filepath.Join(results, "rust-driver"))
	require.NoError(t, err)
	for _, engine := range []string{"postgres", "mysql"} {
		for _, order := range []string{"gr", "rg"} {
			for _, mode := range []string{"merge", "purge"} {
				id := "evals-dlq-" + engine + "-" + order + "-" + mode
				if !t.Run(id, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
					defer cancel()
					key := dlq.Key{TaskCategoryID: 3, SourceCluster: "from", TargetCluster: "to"}
					p := dlq.WorkflowParams{WorkflowType: dlq.WorkflowTypeMerge, MergeParams: dlq.MergeParams{Key: key, MaxMessageID: 3, BatchSize: 3}}
					activities := []string{"read", "re-enqueue", "delete", "read", "re-enqueue", "delete"}
					if mode == "purge" {
						p = dlq.WorkflowParams{WorkflowType: dlq.WorkflowTypeDelete, DeleteParams: dlq.DeleteParams{Key: key, MaxMessageID: 2}}
						activities = []string{"delete"}
					}
					run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowExecutionTimeout: 140 * time.Second, WorkflowTaskTimeout: 15 * time.Second}, dlq.WorkflowName, p)
					require.NoError(t, err)
					rid := run.GetRunID()
					require.NotEmpty(t, rid)
					dir := t.TempDir()
					invoke := func(kind byte, workflow bool, extra ...string) []byte {
						output := filepath.Join(dir, "output")
						var cmd *exec.Cmd
						if kind == 'g' {
							name := "TestDLQServerActivity"
							if workflow {
								name = "TestDLQServerWorkflow"
							}
							cmd = exec.CommandContext(ctx, filepath.Join(os.Getenv("RUNNER_TEMP"), "dlq.test"), "-test.run=^"+name+"$")
						} else {
							cmd = exec.CommandContext(ctx, string(rust), "--ignored", "--exact", "dlq::tests::comparison::replacement::server_poll")
						}
						cmd.Env = append(os.Environ(), "DLQ_REPLY="+output, "DLQ_NS="+ns, "DLQ_QUEUE="+id, "DLQ_ID="+id, "DLQ_RUN="+rid, "DLQ_ADDR="+ts.GetFrontendHostPort(), "DLQ_MODE="+mode, "DLQ_OWNER=s"+order, "DLQ_ENGINE="+engine)
						cmd.Env = append(cmd.Env, extra...)
						logs, err := cmd.CombinedOutput()
						require.NoError(t, err, "%s", logs)
						if !workflow {
							return nil
						}
						data, err := os.ReadFile(output)
						require.NoError(t, err)
						require.NoError(t, os.Remove(output))
						return data
					}
					var expectedAttempts []int32
					var expectedWorkers []string
					var earliest []time.Time
					for step := 0; step <= len(activities); step++ {
						kind := order[step%2]
						var progress dlq.ProgressQueryResponse
						require.NoError(t, json.Unmarshal(invoke(kind, true), &progress))
						last, count := int64(0), int64(0)
						if mode == "merge" && step >= 3 {
							last, count = 2, 3
						}
						if step == len(activities) {
							if mode == "merge" {
								last, count = 3, 4
							} else {
								last = 2
							}
						}
						require.Equal(t, key, progress.DlqKey)
						require.Equal(t, last, progress.LastProcessedMessageID)
						require.Equal(t, count, progress.NumberOfMessagesProcessed)
						t.Logf("workflow=%c step=%d last=%d count=%d", kind, step, last, count)
						if step == len(activities) {
							break
						}
						name := "dlq-" + activities[step] + "-tasks-activity"
						var due time.Time
						for attempt := int32(1); attempt <= 3; attempt++ {
							worker := order[(step+int(attempt))%2]
							identity := "dlq-activity-" + string(worker)
							before, err := cli.DescribeWorkflowExecution(ctx, id, rid)
							require.NoError(t, err)
							require.Len(t, before.PendingActivities, 1)
							a := before.PendingActivities[0]
							require.Equal(t, enums.PENDING_ACTIVITY_STATE_SCHEDULED, a.State)
							require.Equal(t, name, a.GetActivityType().GetName())
							require.Equal(t, attempt, a.Attempt)
							invoke(worker, false, "DLQ_ACTIVITY="+name, "DLQ_ACTIVITY_ID="+a.ActivityId, "DLQ_ATTEMPT="+strconv.Itoa(int(attempt)))
							d, err := cli.DescribeWorkflowExecution(ctx, id, rid)
							require.NoError(t, err)
							if len(d.PendingActivities) == 0 {
								expectedAttempts = append(expectedAttempts, attempt)
								expectedWorkers = append(expectedWorkers, identity)
								earliest = append(earliest, due)
								break
							}
							require.Less(t, attempt, int32(3))
							require.Len(t, d.PendingActivities, 1)
							pending := d.PendingActivities[0]
							require.Equal(t, a.ActivityId, pending.ActivityId)
							require.Equal(t, attempt+1, pending.Attempt)
							require.Equal(t, int32(10), pending.MaximumAttempts)
							require.NotNil(t, pending.LastFailure)
							require.Equal(t, identity, pending.LastWorkerIdentity)
							require.False(t, pending.LastAttemptCompleteTime.AsTime().Before(due.Add(-time.Millisecond)))
							due = pending.ScheduledTime.AsTime()
							interval := due.Sub(pending.LastAttemptCompleteTime.AsTime())
							want := 100 * time.Millisecond
							if attempt == 2 {
								want = 120 * time.Millisecond
								if activities[step] == "delete" {
									want = 200 * time.Millisecond
								}
							}
							t.Logf("server activity=%s worker=%c attempt=%d next=%d interval=%v", name, worker, attempt, pending.Attempt, interval)
							require.InDelta(t, float64(want), float64(interval), float64(5*time.Millisecond))
						}
					}
					require.NoError(t, run.Get(ctx, nil))
					require.Len(t, expectedAttempts, len(activities))
					var cold dlq.ProgressQueryResponse
					require.NoError(t, json.Unmarshal(invoke('g', true), &cold))
					var rustCold dlq.ProgressQueryResponse
					require.NoError(t, json.Unmarshal(invoke('r', true), &rustCold))
					require.Equal(t, cold, rustCold)
					t.Logf("cold queries match last=%d count=%d", cold.LastProcessedMessageID, cold.NumberOfMessagesProcessed)
					require.Equal(t, key, cold.DlqKey)
					if mode == "merge" {
						require.Equal(t, int64(4), cold.NumberOfMessagesProcessed)
						require.Equal(t, int64(3), cold.LastProcessedMessageID)
					} else {
						require.Zero(t, cold.NumberOfMessagesProcessed)
						require.Equal(t, int64(2), cold.LastProcessedMessageID)
					}
					it := cli.GetWorkflowHistory(ctx, id, rid, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
					h := &history.History{}
					var identities []string
					var attempts []int32
					var started, completed []string
					for it.HasNext() {
						ev, err := it.Next()
						require.NoError(t, err)
						h.Events = append(h.Events, ev)
						require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
						require.Nil(t, ev.GetWorkflowTaskTimedOutEventAttributes())
						require.Nil(t, ev.GetActivityTaskTimedOutEventAttributes())
						if w := ev.GetWorkflowTaskCompletedEventAttributes(); w != nil {
							identities = append(identities, w.Identity)
						}
						if a := ev.GetActivityTaskStartedEventAttributes(); a != nil {
							require.Less(t, len(started), len(earliest))
							require.False(t, ev.EventTime.AsTime().Before(earliest[len(started)].Add(-time.Millisecond)))
							started = append(started, a.Identity)
							attempts = append(attempts, a.Attempt)
						}
						if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
							completed = append(completed, a.Identity)
						}
					}
					raw, err := proto.Marshal(h)
					require.NoError(t, err)
					require.NoError(t, os.WriteFile(filepath.Join(results, id+".pb"), raw, 0600))
					require.Equal(t, expectedAttempts, attempts)
					require.Equal(t, expectedWorkers, started)
					require.Equal(t, expectedWorkers, completed)
					t.Logf("activity workers %v", completed)
					require.Len(t, identities, len(activities)+1)
					for i, identity := range identities {
						want := "dlq-go"
						if order[i%2] == 'r' {
							want = "dlq-rust"
						}
						require.Equal(t, want, identity)
					}
					t.Log(fmt.Sprint("verified identities ", identities, " attempts ", attempts))
				}) {
					return
				}
			}
		}
	}
}
