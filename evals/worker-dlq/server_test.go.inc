package temporaltest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	pb "go.temporal.io/server/api/common/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	persistence "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	psql "go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/mysql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/service/history/api/deletedlqtasks"
	"go.temporal.io/server/service/history/api/getdlqtasks"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/worker/dlq"
	"go.temporal.io/server/temporaltest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
					key := dlq.Key{TaskCategoryID: 3, SourceCluster: "from-s" + order + "-" + mode, TargetCluster: "to"}
					addr, verify := openDLQ(t, ctx, engine, id, key, mode)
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
						if !workflow {
							cmd.Env = append(cmd.Env, "DLQ_HISTORY_ADDR="+addr)
						}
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
					verify()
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

// Expose only the two pinned History APIs on a private loopback listener.
// No Temporal service can enqueue or process the synthetic replication tasks.
type fixtureHistory struct {
	hs.UnimplementedHistoryServiceServer
	manager persistence.HistoryTaskQueueManager
	key     *pb.HistoryDLQKey
	merge   bool
	mu      sync.Mutex
	cursor  []byte
	reads   int
	deletes []int64
}

func (h *fixtureHistory) GetDLQTasks(ctx context.Context, r *hs.GetDLQTasksRequest) (*hs.GetDLQTasksResponse, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.merge || !proto.Equal(r.DlqKey, h.key) || r.PageSize != 3 || h.reads >= 2 || !bytes.Equal(r.NextPageToken, h.cursor) {
		return nil, status.Error(codes.InvalidArgument, "unexpected DLQ read or cursor")
	}
	page, err := getdlqtasks.Invoke(ctx, h.manager, tasks.NewDefaultTaskCategoryRegistry(), r)
	if err != nil {
		return nil, err
	}
	if len(page.NextPageToken) == 0 || len(page.DlqTasks) != 3-h.reads {
		return nil, status.Error(codes.Internal, "unexpected QueueV2 page")
	}
	for i, task := range page.DlqTasks {
		if task.Metadata.MessageId != int64(h.reads*3+i) {
			return nil, status.Error(codes.Internal, "unexpected QueueV2 message ID")
		}
	}
	h.cursor = bytes.Clone(page.NextPageToken)
	h.reads++
	return page, nil
}

func (h *fixtureHistory) DeleteDLQTasks(ctx context.Context, r *hs.DeleteDLQTasksRequest) (*hs.DeleteDLQTasksResponse, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	maxID := int64(2)
	if h.merge && h.reads == 2 {
		maxID = 3
	}
	if !proto.Equal(r.DlqKey, h.key) || r.InclusiveMaxTaskMetadata.GetMessageId() != maxID {
		return nil, status.Error(codes.InvalidArgument, "unexpected DLQ range")
	}
	result, err := deletedlqtasks.Invoke(ctx, h.manager, r, tasks.NewDefaultTaskCategoryRegistry())
	if err == nil {
		h.deletes = append(h.deletes, result.MessagesDeleted)
	}
	return result, err
}

func openDLQ(t *testing.T, ctx context.Context, engine, id string, key dlq.Key, mode string) (string, func()) {
	t.Helper()
	cfg := config.SQL{PluginName: postgresql.PluginName, ConnectAddr: "127.0.0.1:5432", ConnectProtocol: "tcp", DatabaseName: "fixture", User: "fixture", Password: "fixture"}
	if engine == "mysql" {
		cfg.PluginName, cfg.ConnectAddr = mysql.PluginName, "127.0.0.1:3306"
	}
	serializer := serialization.NewSerializer()
	factory := psql.NewFactory(cfg, resolver.NewNoopResolver(), "to", log.NewNoopLogger(), metrics.NoopMetricsHandler, serializer)
	t.Cleanup(factory.Close)
	queue, err := factory.NewQueueV2()
	require.NoError(t, err)
	manager := persistence.NewHistoryTaskQueueManager(queue, serializer)
	t.Cleanup(manager.Close)
	selected := persistence.QueueKey{QueueType: persistence.QueueTypeHistoryDLQ, Category: tasks.CategoryReplication, SourceCluster: key.SourceCluster, TargetCluster: key.TargetCluster}
	sibling := selected
	sibling.TargetCluster = "unselected"
	read := func(k persistence.QueueKey) []persistence.RawHistoryTask {
		page, err := manager.ReadRawTasks(ctx, &persistence.ReadTasksRequest{QueueKey: k, PageSize: 20})
		require.NoError(t, err)
		return page.Tasks
	}
	seed := func(k persistence.QueueKey, n int) []persistence.RawHistoryTask {
		_, err := manager.CreateQueue(ctx, &persistence.CreateQueueRequest{QueueKey: k})
		require.NoError(t, err)
		for i := 0; i < n; i++ {
			task := &tasks.HistoryReplicationTask{WorkflowKey: definition.NewWorkflowKey("11111111-1111-4111-8111-111111111111", id+"-"+k.TargetCluster, "22222222-2222-4222-8222-222222222222"), TaskID: int64(i + 1), VisibilityTimestamp: time.Unix(1700000000, 0).UTC(), FirstEventID: 1, NextEventID: 2, Version: 1, BranchToken: []byte{byte(i), 255}}
			resp, err := manager.EnqueueTask(ctx, &persistence.EnqueueTaskRequest{QueueType: k.QueueType, SourceCluster: k.SourceCluster, TargetCluster: k.TargetCluster, SourceShardID: 1 + i%2, Task: task})
			require.NoError(t, err)
			require.Equal(t, int64(i), resp.Metadata.ID)
		}
		rows := read(k)
		require.Len(t, rows, n)
		return rows
	}
	n := 4
	if mode == "merge" {
		n++
	}
	rows, guard := seed(selected, n), seed(sibling, 2)
	var blobs []string
	for _, row := range rows {
		blobs = append(blobs, fmt.Sprintf("%x", row.Payload.Blob.Data))
	}
	data, err := json.Marshal(map[string]any{"name": selected.GetQueueName(), "sibling": sibling.GetQueueName(), "blobs": blobs})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("QUEUE_RESULTS"), id+"-seed.json"), data, 0600))
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	h := &fixtureHistory{manager: manager, key: &pb.HistoryDLQKey{TaskCategory: 3, SourceCluster: key.SourceCluster, TargetCluster: key.TargetCluster}, merge: mode == "merge"}
	hs.RegisterHistoryServiceServer(server, h)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return listener.Addr().String(), func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		want := []int64{3, 0, 0}
		if h.merge {
			require.Equal(t, 2, h.reads)
			want = append(want, 1)
		}
		require.Equal(t, want, h.deletes)
		check := func(k persistence.QueueKey, expected []persistence.RawHistoryTask) {
			got := read(k)
			require.Len(t, got, len(expected))
			for i, task := range got {
				require.Equal(t, expected[i].MessageMetadata, task.MessageMetadata)
				require.True(t, proto.Equal(expected[i].Payload, task.Payload))
			}
		}
		check(selected, rows[n-1:])
		check(sibling, guard)
		t.Logf("QueueV2 %s reads=%d deletes=%v survivor=%d sibling=%d", engine, h.reads, h.deletes, n-1, len(guard))
	}
}
