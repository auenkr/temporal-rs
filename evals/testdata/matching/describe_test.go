package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	internalpb "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestMatchingDescribeParity(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "matching_describe" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	environment, err := serverEnvironment()
	check(err)
	impl := map[string]string{"matching": cluster.Go, "worker": cluster.Go, "frontend": cluster.Go, "history": cluster.Go}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: environment, LogDir: os.Getenv("RESULTS")})
	check(err)
	defer servers.Kill()
	original := servers.PIDs()
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	frontend := wf.NewWorkflowServiceClient(conn)
	namespace := "describe-" + uuid.NewString()
	_, err = frontend.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	check(err)
	ns, err := frontend.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: namespace})
	check(err)
	id := ns.NamespaceInfo.Id
	want := map[string]proto.Message{}
	for _, owner := range []string{cluster.Go, cluster.Rust} {
		if owner == cluster.Rust {
			check(servers.SwapMatching(ctx, owner))
			for service, pid := range original {
				if service != "matching" && servers.PIDs()[service] != pid {
					t.Fatalf("peer changed: %s", service)
				}
			}
		}
		direct, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		client := matching.NewMatchingServiceClient(direct)
		compare := func(label string, message proto.Message) {
			t.Helper()
			t.Logf("%s %s: %v", owner, label, message)
			if owner == cluster.Go {
				want[label] = proto.Clone(message)
			} else if !proto.Equal(want[label], message) {
				t.Errorf("%s: Go=%v Rust=%v", label, want[label], message)
			}
		}
		queue := &queuepb.TaskQueue{Name: "describe-" + owner, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
		workflow := enumspb.TASK_QUEUE_TYPE_WORKFLOW
		activity := enumspb.TASK_QUEUE_TYPE_ACTIVITY
		deadline := time.Now().Add(60 * time.Second)
		for {
			list, err := frontend.ListTaskQueuePartitions(ctx, &wf.ListTaskQueuePartitionsRequest{Namespace: namespace, TaskQueue: queue})
			if err != nil && time.Now().Before(deadline) {
				time.Sleep(time.Second)
				continue
			}
			check(err)
			for _, entries := range [][]*queuepb.TaskQueuePartitionMetadata{list.WorkflowTaskQueuePartitions, list.ActivityTaskQueuePartitions} {
				if len(entries) != 2 {
					t.Fatalf("unexpected partition count: %v", list)
				}
				for _, entry := range entries {
					entry.Key = strings.ReplaceAll(entry.Key, queue.Name, "queue")
				}
			}
			compare("list", list)
			break
		}
		partition := &matching.DescribeTaskQueuePartitionRequest{
			NamespaceId: id, TaskQueuePartition: &internalpb.TaskQueuePartition{TaskQueue: queue.Name, TaskQueueType: workflow},
			OnlyIfLoaded: true,
		}
		_, err = client.DescribeTaskQueuePartition(ctx, partition)
		compare("nil-versions", status.Convert(err).Proto())
		partition.Versions = &queuepb.TaskQueueVersionSelection{Unversioned: true}
		_, err = client.DescribeTaskQueuePartition(ctx, partition)
		compare("cold", status.Convert(err).Proto())
		partition.OnlyIfLoaded = false
		for index, priority := range []int32{1, 3, 5} {
			target := proto.Clone(queue).(*queuepb.TaskQueue)
			if index != 0 {
				target.Name = fmt.Sprintf("/_sys/%s/%d", queue.Name, index)
			}
			_, err = client.AddWorkflowTask(ctx, &matching.AddWorkflowTaskRequest{
				NamespaceId: id, TaskQueue: target, ScheduledEventId: 2,
				Execution: &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
				Priority:  &commonpb.Priority{PriorityKey: priority},
			})
			check(err)
		}
		time.Sleep(2 * time.Second)
		for index := range int32(3) {
			partition.TaskQueuePartition.PartitionId = &internalpb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: index}
			partition.ReportStats, partition.ReportPollers, partition.ReportInternalTaskQueueStatus = true, true, true
			partition.OnlyIfLoaded = true
			response, err := client.DescribeTaskQueuePartition(ctx, partition)
			check(err)
			info := response.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo()
			if info.GetTaskQueueStats().GetApproximateBacklogCount() != 1 {
				t.Errorf("%s partition %d: %v", owner, index, response)
			}
			normalizeDescribeStats(info.TaskQueueStats)
			for _, stats := range info.TaskQueueStatsByPriorityKey {
				normalizeDescribeStats(stats)
			}
			compare(fmt.Sprintf("partition-%d", index), response)
		}
		partition.ReportStats, partition.ReportPollers, partition.ReportInternalTaskQueueStatus = false, false, false
		partition.Versions = &queuepb.TaskQueueVersionSelection{BuildIds: []string{"", "build", "build", "deploy:v1"}}
		selected, err := client.DescribeTaskQueuePartition(ctx, partition)
		check(err)
		compare("selected", selected)
		partition.Versions = &queuepb.TaskQueueVersionSelection{AllActive: true}
		active, err := client.DescribeTaskQueuePartition(ctx, partition)
		check(err)
		compare("active", active)
		request := &wf.DescribeTaskQueueRequest{Namespace: namespace, TaskQueue: queue, TaskQueueType: workflow, ReportStats: true, ReportConfig: true, IncludeTaskQueueStatus: true}
		legacy, err := frontend.DescribeTaskQueue(ctx, request)
		check(err)
		if legacy.GetStats().GetApproximateBacklogCount() != 3 {
			t.Errorf("%s missing backlog: %v", owner, legacy)
		}
		normalizeDescribeStats(legacy.Stats)
		for _, stats := range legacy.StatsByPriorityKey {
			normalizeDescribeStats(stats)
		}
		compare("legacy", legacy)
		pollCtx, stopPoll := context.WithTimeout(ctx, 65*time.Second)
		pollDone := make(chan error, 1)
		go func() {
			_, err := client.PollActivityTaskQueue(pollCtx, &matching.PollActivityTaskQueueRequest{
				NamespaceId: id, PollerId: uuid.NewString(),
				PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: namespace, TaskQueue: queue, Identity: "describe-worker"},
			})
			pollDone <- err
		}()
		activityPartition := &matching.DescribeTaskQueuePartitionRequest{
			NamespaceId: id, TaskQueuePartition: &internalpb.TaskQueuePartition{TaskQueue: queue.Name, TaskQueueType: activity},
			Versions: &queuepb.TaskQueueVersionSelection{Unversioned: true}, ReportPollers: true,
		}
		deadline = time.Now().Add(15 * time.Second)
		for {
			response, err := client.DescribeTaskQueuePartition(ctx, activityPartition)
			check(err)
			pollers := response.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetPollers()
			if len(pollers) == 1 && pollers[0].Identity == "describe-worker" && pollers[0].LastAccessTime != nil {
				pollers[0].LastAccessTime = nil
				compare("activity-pollers", response)
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("missing activity poller: %v", response)
			}
			select {
			case err := <-pollDone:
				t.Fatalf("poll ended early: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
		}
		activityPartition.ReportPollers = false
		hidden, err := client.DescribeTaskQueuePartition(ctx, activityPartition)
		check(err)
		compare("hidden-pollers", hidden)
		request.ApiMode = enumspb.DESCRIBE_TASK_QUEUE_MODE_ENHANCED
		request.IncludeTaskQueueStatus, request.ReportConfig, request.ReportPollers = false, false, true
		request.Versions = &queuepb.TaskQueueVersionSelection{Unversioned: true}
		request.ReportTaskReachability = true
		for index, types := range [][]enumspb.TaskQueueType{{workflow}, {workflow, activity}, {workflow, activity}} {
			request.TaskQueueTypes = types
			response, err := frontend.DescribeTaskQueue(ctx, request)
			check(err)
			for _, version := range response.VersionsInfo {
				for _, info := range version.TypesInfo {
					normalizeDescribeStats(info.Stats)
					for _, poller := range info.Pollers {
						poller.LastAccessTime = nil
					}
				}
			}
			compare(fmt.Sprintf("enhanced-%d", index), response)
		}
		stopPoll()
		<-pollDone
		check(direct.Close())
	}
}

func normalizeDescribeStats(stats *queuepb.TaskQueueStats) {
	if stats == nil {
		return
	}
	if stats.ApproximateBacklogAge.AsDuration() > 0 {
		stats.ApproximateBacklogAge = durationpb.New(time.Second)
	}
	if stats.TasksAddRate > 0 {
		stats.TasksAddRate = 1
	}
}
