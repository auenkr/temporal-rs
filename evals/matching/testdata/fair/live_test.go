package main

import (
	"context"
	"fmt"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/gocql/gocql"
	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	queue "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	internal "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestCassandraFairReplacement(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_fair_cassandra_go" || os.Getenv("MATCHING_CASSANDRA_CONFIG") == "" {
		t.Fatal("requires disposable Cassandra Actions fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	wait := func(label string, ready func() bool) {
		t.Helper()
		deadline := time.Now().Add(time.Minute)
		for !ready() {
			if ctx.Err() != nil || time.Now().After(deadline) {
				t.Fatalf("timeout: %s", label)
			}
			time.Sleep(time.Second)
		}
	}
	config := gocql.NewCluster("127.0.0.1")
	config.Keyspace = os.Getenv("DBNAME")
	config.DisableInitialHostLookup = true
	db, err := config.CreateSession()
	check(err)
	defer db.Close()
	environment, err := serverEnvironment()
	check(err)
	environment = append(environment, "TEMPORAL_SERVER_CONFIG_FILE_PATH="+os.Getenv("MATCHING_CASSANDRA_CONFIG"))
	servers, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
		Impl:     map[string]string{"frontend": cluster.Go, "matching": cluster.Go, "history": cluster.Go, "worker": cluster.Go},
		Env:      environment, LogDir: os.Getenv("RESULTS"),
	})
	check(err)
	defer servers.Kill()
	pids := servers.PIDs()
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	frontend := wf.NewWorkflowServiceClient(conn)
	inspector := admin.NewAdminServiceClient(conn)
	namespace := "fair-" + uuid.NewString()
	_, err = frontend.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	check(err)
	ns, err := frontend.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: namespace})
	check(err)
	id, err := gocql.ParseUUID(ns.NamespaceInfo.Id)
	check(err)
	owner := cluster.Go
	for _, next := range []string{cluster.Go, cluster.Rust, cluster.Rust, cluster.Go} {
		label := owner + "-to-" + next
		target := &queue.TaskQueue{Name: "fair-" + label, Kind: enums.TASK_QUEUE_KIND_NORMAL}
		pending := map[string]string{}
		priorities := map[string]*common.Priority{}
		for index := range 8 {
			wid := uuid.NewString()
			priority := &common.Priority{PriorityKey: int32(1 + 4*(index/4)), FairnessKey: fmt.Sprintf("tenant-%d", index%2), FairnessWeight: float32(1 + index%2)}
			started, err := frontend.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
				Namespace: namespace, WorkflowId: wid, RequestId: uuid.NewString(), TaskQueue: target, Priority: priority,
				WorkflowType: &common.WorkflowType{Name: "fair"}, WorkflowTaskTimeout: durationpb.New(time.Minute),
			})
			check(err)
			pending[wid], priorities[wid] = started.RunId, priority
		}
		rows := func() (int64, map[string]string) {
			iter := db.Query(`SELECT type,pass,task_id,range_id,task FROM tasks_v2 WHERE namespace_id=? AND task_queue_name=? AND task_queue_type=1`, id, target.Name).WithContext(ctx).Iter()
			var kind int
			var pass, taskID, lease, current int64
			var data []byte
			stored := map[string]string{}
			for iter.Scan(&kind, &pass, &taskID, &lease, &data) {
				if kind == 1 {
					current = lease
					continue
				}
				var task persistence.AllocatedTaskInfo
				check(proto.Unmarshal(data, &task))
				info := task.GetData()
				wid := info.GetWorkflowId()
				if pass <= 0 || task.TaskPass != pass || task.TaskId != taskID || info.GetNamespaceId() != ns.NamespaceInfo.Id || pending[wid] == "" || pending[wid] != info.GetRunId() || !proto.Equal(priorities[wid], info.GetPriority()) || stored[wid] != "" {
					t.Fatalf("%s invalid row %d/%d/%d: %v", label, kind, pass, taskID, &task)
				}
				stored[wid] = fmt.Sprintf("%d:%d:%d:%x", kind, pass, taskID, data)
			}
			check(iter.Close())
			return current, stored
		}
		report := func(count int64) bool {
			response, err := inspector.DescribeTaskQueuePartition(ctx, &admin.DescribeTaskQueuePartitionRequest{
				Namespace: namespace, BuildIds: &queue.TaskQueueVersionSelection{Unversioned: true},
				TaskQueuePartition: &internal.TaskQueuePartition{TaskQueue: target.Name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW},
			})
			if err != nil {
				t.Log(err)
				return false
			}
			info := response.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo()
			stats := info.GetTaskQueueStatsByPriorityKey()
			t.Logf("%s owner=%s total=%v priorities=%v", label, owner, info.GetTaskQueueStats(), stats)
			return info.GetTaskQueueStats() != nil && info.GetTaskQueueStats().ApproximateBacklogCount == count && stats[1].GetApproximateBacklogCount() == count/2 && stats[5].GetApproximateBacklogCount() == count/2
		}
		wait(label+" persisted fair tasks", func() bool {
			lease, stored := rows()
			return lease > 0 && len(stored) == 8 && report(8)
		})
		time.Sleep(5 * time.Second)
		before, stored := rows()
		check(servers.SwapMatching(ctx, next))
		owner = next
		for service, pid := range pids {
			if service != "matching" && servers.PIDs()[service] != pid {
				t.Fatalf("peer changed: %s", service)
			}
		}
		wait(label+" recovered backlog", func() bool { return report(8) })
		after, recovered := rows()
		if after <= before || !maps.Equal(stored, recovered) {
			t.Fatalf("%s lease %d -> %d, rows %d -> %d", label, before, after, len(stored), len(recovered))
		}
		seen := map[string]bool{}
		for range pending {
			task, err := frontend.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: namespace, TaskQueue: target, Identity: "fair-eval"})
			check(err)
			execution := task.WorkflowExecution
			wid := execution.GetWorkflowId()
			if seen[wid] || pending[wid] == "" || pending[wid] != execution.GetRunId() {
				t.Fatalf("%s duplicate or unexpected delivery %v", label, execution)
			}
			seen[wid] = true
			_, err = frontend.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
				Namespace: namespace, TaskToken: task.TaskToken, Identity: "fair-eval",
				Commands: []*command.Command{{
					CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
					Attributes:  &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}},
				}},
			})
			check(err)
			history, err := frontend.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: namespace, Execution: execution})
			check(err)
			events := history.GetHistory().GetEvents()
			if len(events) != 5 || events[3].EventType != enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED || events[4].EventType != enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
				t.Fatalf("%s unexpected history: %v", label, history)
			}
		}
		wait(label+" drain", func() bool {
			lease, remaining := rows()
			return lease == after && len(remaining) == 0 && report(0)
		})
		t.Logf("%s range=%d->%d delivered=%d drained", label, before, after, len(seen))
	}
}
