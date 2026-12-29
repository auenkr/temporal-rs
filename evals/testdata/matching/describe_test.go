package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/prometheus/common/expfmt"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	internalpb "go.temporal.io/server/api/taskqueue/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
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
	t.Setenv("EVALS_SCENARIO", "matching_describe") // Matching serves its metrics on 9097.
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
		t.Setenv("MATCHING_TRACE_CALLER", "evals")
		t.Setenv("MATCHING_TRACE_DIR", filepath.Join(os.Getenv("RESULTS"), "trace", owner))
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
			directList, err := client.ListTaskQueuePartitions(ctx, &matching.ListTaskQueuePartitionsRequest{Namespace: namespace, NamespaceId: id, TaskQueue: queue})
			check(err)
			for _, entries := range [][]*queuepb.TaskQueuePartitionMetadata{directList.WorkflowTaskQueuePartitions, directList.ActivityTaskQueuePartitions} {
				for _, entry := range entries {
					entry.Key = strings.ReplaceAll(entry.Key, queue.Name, "queue")
				}
			}
			compare("ListTaskQueuePartitions", directList)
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
		compare("DescribeTaskQueuePartition-cold", status.Convert(err).Proto())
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
		deployment := &deploymentspb.WorkerDeploymentVersion{DeploymentName: "reports", BuildId: "v1"}
		for index, priority := range []int32{1, 5} {
			target := proto.Clone(queue).(*queuepb.TaskQueue)
			if index != 0 {
				target.Name = "/_sys/" + queue.Name + "/1"
			}
			_, err = client.AddWorkflowTask(ctx, &matching.AddWorkflowTaskRequest{
				NamespaceId: id, TaskQueue: target, ScheduledEventId: 2,
				Execution:        &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
				Priority:         &commonpb.Priority{PriorityKey: priority},
				VersionDirective: &internalpb.TaskVersionDirective{Behavior: enumspb.VERSIONING_BEHAVIOR_PINNED, DeploymentVersion: deployment},
			})
			check(err)
		}
		time.Sleep(2 * time.Second)
		versioned, err := client.DescribeVersionedTaskQueues(ctx, &matching.DescribeVersionedTaskQueuesRequest{
			NamespaceId: id, TaskQueue: queue, TaskQueueType: workflow,
			Version: deployment,
			VersionTaskQueues: []*matching.DescribeVersionedTaskQueuesRequest_VersionTaskQueue{
				{Name: queue.Name, Type: workflow}, {Name: queue.Name, Type: activity},
			},
		})
		check(err)
		if len(versioned.VersionTaskQueues) != 2 {
			t.Fatalf("missing versioned queues: %v", versioned)
		}
		for _, entry := range versioned.VersionTaskQueues {
			if entry.Type == workflow && (entry.Stats.GetApproximateBacklogCount() != 2 || entry.StatsByPriorityKey[1].GetApproximateBacklogCount() != 1 || entry.StatsByPriorityKey[5].GetApproximateBacklogCount() != 1) {
				t.Errorf("unexpected deployment backlog: %v", entry)
			}
			entry.Name = strings.ReplaceAll(entry.Name, queue.Name, "queue")
			normalizeDescribeStats(entry.Stats)
			for _, stats := range entry.StatsByPriorityKey {
				normalizeDescribeStats(stats)
			}
		}
		compare("DescribeVersionedTaskQueues", versioned)
		_, err = client.RecordWorkerHeartbeat(ctx, &matching.RecordWorkerHeartbeatRequest{
			NamespaceId: id, HeartbeartRequest: &wf.RecordWorkerHeartbeatRequest{
				Namespace: namespace, WorkerHeartbeat: []*workerpb.WorkerHeartbeat{
					{WorkerInstanceKey: "one", WorkerIdentity: "reporter", TaskQueue: "reports", TotalStickyCacheHit: 7},
					{WorkerInstanceKey: "two", TaskQueue: "other"},
				},
			},
		})
		check(err)
		query := "TaskQueue = 'reports'"
		count, err := client.CountWorkers(ctx, &matching.CountWorkersRequest{
			NamespaceId: id, CountRequest: &wf.CountWorkersRequest{Namespace: namespace, Query: query},
		})
		check(err)
		compare("CountWorkers", count)
		workers, err := client.ListWorkers(ctx, &matching.ListWorkersRequest{
			NamespaceId: id, ListRequest: &wf.ListWorkersRequest{Namespace: namespace, Query: query, PageSize: 10},
		})
		check(err)
		if count.Count != 1 || len(workers.Workers) != 1 || workers.Workers[0].WorkerInstanceKey != "one" {
			t.Fatalf("worker filter: count=%v list=%v", count, workers)
		}
		compare("ListWorkers", workers)
		lookup := &matching.DescribeWorkerRequest{NamespaceId: id, Request: &wf.DescribeWorkerRequest{Namespace: namespace, WorkerInstanceKey: "one"}}
		worker, err := client.DescribeWorker(ctx, lookup)
		check(err)
		compare("DescribeWorker", worker)
		lookup.Request.WorkerInstanceKey = "missing"
		_, err = client.DescribeWorker(ctx, lookup)
		compare("DescribeWorker-missing", status.Convert(err).Proto())
		keys := []string{"a", "b", "c", "one", "two"}
		_, err = client.RecordWorkerHeartbeat(ctx, &matching.RecordWorkerHeartbeatRequest{
			NamespaceId: id, HeartbeartRequest: &wf.RecordWorkerHeartbeatRequest{
				Namespace: namespace, WorkerHeartbeat: []*workerpb.WorkerHeartbeat{
					{WorkerInstanceKey: "c", TaskQueue: "reports"}, {WorkerInstanceKey: "b", TaskQueue: "reports"},
					{WorkerInstanceKey: "a", TaskQueue: "reports"}, {WorkerInstanceKey: "b", TaskQueue: "reports"},
				},
			},
		})
		check(err)
		for _, size := range []int32{1, 2, 5, 6} {
			list := &wf.ListWorkersRequest{Namespace: namespace, PageSize: size}
			for offset := 0; offset < len(keys); offset += int(size) {
				page, err := client.ListWorkers(ctx, &matching.ListWorkersRequest{NamespaceId: id, ListRequest: list})
				check(err)
				end := min(offset+int(size), len(keys))
				if len(page.Workers) != end-offset || len(page.WorkersInfo) != end-offset || (len(page.NextPageToken) > 0) != (end < len(keys)) {
					t.Fatalf("size %d offset %d: %v", size, offset, page)
				}
				for index, key := range keys[offset:end] {
					if page.Workers[index].WorkerInstanceKey != key || page.WorkersInfo[index].GetWorkerHeartbeat().GetWorkerInstanceKey() != key {
						t.Fatalf("expected %s at %d: %v", key, offset+index, page)
					}
				}
				label := fmt.Sprintf("page-%d-%d", size, offset)
				compare(label, page)
				list.NextPageToken = want[label].(*matching.ListWorkersResponse).NextPageToken
			}
		}
		for _, token := range []string{`{"l":"bb"}`, `{"l":"z"}`, `null`, `{"L":"a","l":"b"}`, `{"l":"b","L":"a"}`, `{"l":"b","l":null}`, `{"l":42,"l":"a"}`, `{"l":42}`, `bad`} {
			page, err := client.ListWorkers(ctx, &matching.ListWorkersRequest{
				NamespaceId: id, ListRequest: &wf.ListWorkersRequest{Namespace: namespace, PageSize: 2, NextPageToken: []byte(token)},
			})
			if err != nil {
				compare("token-"+token, status.Convert(err).Proto())
			} else {
				compare("token-"+token, page)
			}
		}
		// A V2 build ID may also parse as a V32 version. The loaded queue wins.
		const build = "legacy:blue"
		family := "legacy-" + owner
		directive := &internalpb.TaskVersionDirective{
			BuildId: &internalpb.TaskVersionDirective_AssignedBuildId{AssignedBuildId: build},
		}
		_, err = client.AddWorkflowTask(ctx, &matching.AddWorkflowTaskRequest{
			NamespaceId: id, ScheduledEventId: 2, VersionDirective: directive,
			TaskQueue: &queuepb.TaskQueue{Name: "/_sys/" + family + "/1", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Execution: &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
		})
		check(err)
		time.Sleep(2 * time.Second)
		legacyBuild, err := client.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
			NamespaceId: id, OnlyIfLoaded: true, ReportStats: true,
			TaskQueuePartition: &internalpb.TaskQueuePartition{
				TaskQueue: family, TaskQueueType: workflow,
				PartitionId: &internalpb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 1},
			},
			Versions: &queuepb.TaskQueueVersionSelection{BuildIds: []string{build}},
		})
		check(err)
		info := legacyBuild.VersionsInfoInternal[build].GetPhysicalTaskQueueInfo()
		if len(legacyBuild.VersionsInfoInternal) != 1 || info.GetTaskQueueStats().GetApproximateBacklogCount() != 1 {
			t.Fatalf("%s lost loaded build backlog: %v", owner, legacyBuild)
		}
		normalizeDescribeStats(info.TaskQueueStats)
		for _, stats := range info.TaskQueueStatsByPriorityKey {
			normalizeDescribeStats(stats)
		}
		compare("loaded-build-partition", legacyBuild)
		inspectVersionQueues(t, ctx, client, owner, namespace, id, compare)
		inspectIdlePartitions(t, ctx, client, owner, id, compare)
		inspectDefaultQueueActivity(t, ctx, client, owner, id, compare)
		inspectWaitingTask(t, ctx, client, owner, id, compare)
		inspectTransfer(t, ctx, servers, admin.NewAdminServiceClient(conn), direct, namespace, id, compare)
		check(direct.Close())
	}
}

// inspectVersionQueues covers loaded queues whose report is not simply their own backlog.
func inspectVersionQueues(t *testing.T, ctx context.Context, client matching.MatchingServiceClient, owner, namespace, id string, compare func(string, proto.Message)) {
	t.Helper()
	const workflow = enumspb.TASK_QUEUE_TYPE_WORKFLOW
	describe := func(label string, partition *internalpb.TaskQueuePartition, versions *queuepb.TaskQueueVersionSelection, key string) {
		t.Helper()
		response, err := client.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
			NamespaceId: id, TaskQueuePartition: partition, Versions: versions,
			OnlyIfLoaded: true, ReportStats: true, ReportInternalTaskQueueStatus: true,
		})
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		info := response.VersionsInfoInternal[key].GetPhysicalTaskQueueInfo()
		if len(response.VersionsInfoInternal) != 1 || info.GetTaskQueueStats().GetApproximateBacklogCount() != 1 {
			t.Errorf("%s %s: expected one task under %q: %v", owner, label, key, response)
		}
		for _, version := range response.VersionsInfoInternal {
			normalizeDescribeStats(version.GetPhysicalTaskQueueInfo().GetTaskQueueStats())
			for _, stats := range version.GetPhysicalTaskQueueInfo().GetTaskQueueStatsByPriorityKey() {
				normalizeDescribeStats(stats)
			}
		}
		compare(label, response)
	}
	// The name of the unversioned queue selects a loaded queue without a deployment.
	unversioned := &queuepb.TaskQueueVersionSelection{BuildIds: []string{"__unversioned__"}}
	describe("unversioned-name-build", &internalpb.TaskQueuePartition{
		TaskQueue: "legacy-" + owner, TaskQueueType: workflow,
		PartitionId: &internalpb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 1},
	}, unversioned, "legacy:blue")

	// A task of a version set is stored in the default queue and only matched in the queue of the set.
	family := "set-" + owner
	_, err := client.UpdateWorkerBuildIdCompatibility(ctx, &matching.UpdateWorkerBuildIdCompatibilityRequest{
		NamespaceId: id, TaskQueue: family,
		Operation: &matching.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest_{
			ApplyPublicRequest: &matching.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest{
				Request: &wf.UpdateWorkerBuildIdCompatibilityRequest{
					Namespace: namespace, TaskQueue: family,
					Operation: &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{AddNewBuildIdInNewDefaultSet: "set-build"},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.AddWorkflowTask(ctx, &matching.AddWorkflowTaskRequest{
		NamespaceId: id, ScheduledEventId: 2,
		VersionDirective: &internalpb.TaskVersionDirective{
			BuildId: &internalpb.TaskVersionDirective_AssignedBuildId{AssignedBuildId: "set-build"},
		},
		TaskQueue: &queuepb.TaskQueue{Name: family, Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Execution: &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	root := &internalpb.TaskQueuePartition{TaskQueue: family, TaskQueueType: workflow}
	describe("version-set-active", root, &queuepb.TaskQueueVersionSelection{AllActive: true}, "")
	describe("version-set-scaler", root, &queuepb.TaskQueueVersionSelection{AllActive: true, Unversioned: true}, "")
	describe("unversioned-name-set", root, unversioned, "")

	want := map[string]float64{"__unversioned__/3": 1}
	var got map[string]float64
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(time.Second) {
		got, err = logicalBacklog(ctx, family)
		if err == nil && maps.Equal(got, want) {
			break
		}
	}
	t.Logf("%s version set backlog gauge: %v %v", owner, got, err)
	if err != nil || !maps.Equal(got, want) {
		t.Errorf("%s version set backlog gauge: got=%v want=%v err=%v", owner, got, want, err)
	}

	// Sticky partitions only have the default queue. A second one would share its database row.
	sticky := &matching.DescribeTaskQueuePartitionRequest{
		NamespaceId: id, ReportStats: true,
		TaskQueuePartition: &internalpb.TaskQueuePartition{
			TaskQueue: family, TaskQueueType: workflow,
			PartitionId: &internalpb.TaskQueuePartition_StickyName{StickyName: "sticky-" + owner},
		},
	}
	for _, build := range []string{"build", "deploy:v1"} {
		sticky.Versions = &queuepb.TaskQueueVersionSelection{BuildIds: []string{build}}
		_, err = client.DescribeTaskQueuePartition(ctx, sticky)
		compare("sticky-"+build, status.Convert(err).Proto())
	}
	sticky.Versions = &queuepb.TaskQueueVersionSelection{AllActive: true, Unversioned: true}
	loaded, err := client.DescribeTaskQueuePartition(ctx, sticky)
	if err != nil {
		t.Fatal(err)
	}
	compare("sticky-default", loaded)
}

// logicalBacklog reads the backlog gauge of the root workflow partition by version and priority.
func logicalBacklog(ctx context.Context, queue string) (map[string]float64, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:9097/metrics", nil)
	if err != nil {
		return nil, err
	}
	response, err := (&http.Client{Timeout: 3 * time.Second}).Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	var parser expfmt.TextParser
	families, err := parser.TextToMetricFamilies(response.Body)
	if err != nil {
		return nil, err
	}
	queue = strings.ReplaceAll(queue, "-", "_") // As the metrics reporters do.
	backlog := map[string]float64{}
	for _, sample := range families["approximate_backlog_count"].GetMetric() {
		labels := map[string]string{}
		for _, label := range sample.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		if labels["taskqueue"] == queue && labels["partition"] == "0" && labels["task_type"] == "Workflow" {
			backlog[labels["worker_version"]+"/"+labels["task_priority"]] = sample.GetGauge().GetValue()
		}
	}
	return backlog, nil
}

// inspectIdlePartitions checks that looking at a loaded partition does not keep it loaded. The
// partition scaler looks at all partitions this way. Partitions 5 and 6 are above the read count,
// so that a root that is loaded again does not load them. describe.yaml sets the idle time.
func inspectIdlePartitions(t *testing.T, ctx context.Context, client matching.MatchingServiceClient, owner, id string, compare func(string, proto.Message)) {
	t.Helper()
	// The number of calls and errors while a partition closes depend on timing.
	t.Setenv("MATCHING_TRACE_DIR", "")
	partition := func(number int32) *internalpb.TaskQueuePartition {
		return &internalpb.TaskQueuePartition{
			TaskQueue: "idle-" + owner, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId: &internalpb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: number},
		}
	}
	request := &matching.DescribeTaskQueuePartitionRequest{
		NamespaceId: id, TaskQueuePartition: partition(5),
		Versions: &queuepb.TaskQueueVersionSelection{Unversioned: true},
	}
	if _, err := client.DescribeTaskQueuePartition(ctx, request); err != nil {
		t.Fatal(err)
	}
	force := &matching.ForceLoadTaskQueuePartitionRequest{NamespaceId: id, TaskQueuePartition: partition(6)}
	forced, err := client.ForceLoadTaskQueuePartition(ctx, force)
	if err != nil {
		t.Fatal(err)
	}
	compare("idle-force-load", forced)
	request.OnlyIfLoaded = true
	request.Versions = &queuepb.TaskQueueVersionSelection{BuildIds: []string{"deploy:v1"}}
	started := time.Now()
	var described, reloaded time.Duration
	var unloaded error
	for time.Since(started) < 30*time.Second && (described == 0 || reloaded == 0) {
		time.Sleep(500 * time.Millisecond)
		if described == 0 {
			_, err := client.DescribeTaskQueuePartition(ctx, request)
			if status.Code(err) == codes.FailedPrecondition {
				described, unloaded = time.Since(started), err
			} else if err != nil {
				t.Logf("%s describe while unloading: %v", owner, err)
			}
		}
		if reloaded == 0 {
			forced, err := client.ForceLoadTaskQueuePartition(ctx, force)
			if err != nil {
				t.Logf("%s force load while unloading: %v", owner, err)
			} else if forced.WasUnloaded {
				reloaded = time.Since(started)
			}
		}
	}
	t.Logf("%s idle partitions: described one unloaded after %v, forced one after %v", owner, described, reloaded)
	if described == 0 {
		t.Errorf("%s: DescribeTaskQueuePartition with OnlyIfLoaded keeps the partition loaded", owner)
	}
	if reloaded == 0 {
		t.Errorf("%s: ForceLoadTaskQueuePartition keeps the partition loaded", owner)
	}
	compare("idle-unloaded", status.Convert(unloaded).Proto())
}

// inspectDefaultQueueActivity checks which requests keep the default queue of a partition alive,
// and with it the partition, and how worker command partitions handle versions. Partitions from 5
// are above the read count, so that a root does not load them. describe.yaml sets the idle time.
func inspectDefaultQueueActivity(t *testing.T, ctx context.Context, client matching.MatchingServiceClient, owner, id string, compare func(string, proto.Message)) {
	t.Helper()
	// The number of calls depends on timing.
	t.Setenv("MATCHING_TRACE_DIR", "")
	const (
		workflow = enumspb.TASK_QUEUE_TYPE_WORKFLOW
		nexus    = enumspb.TASK_QUEUE_TYPE_NEXUS
		commands = enumspb.TASK_QUEUE_KIND_WORKER_COMMANDS
	)
	// A worker command partition has the same key as the Nexus root of its family, so whichever
	// loads first serves both. The commands need a family without Nexus tasks.
	family, commandFamily := "live-"+owner, "live-commands-"+owner
	for _, name := range []string{family, commandFamily} {
		setCurrentVersion(t, ctx, client, id, name)
	}
	numbered := func(kind enumspb.TaskQueueType, number int32) *internalpb.TaskQueuePartition {
		return &internalpb.TaskQueuePartition{
			TaskQueue: family, TaskQueueType: kind,
			PartitionId: &internalpb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: number},
		}
	}
	commandPartition := &internalpb.TaskQueuePartition{
		TaskQueue: commandFamily, TaskQueueType: nexus,
		PartitionId: &internalpb.TaskQueuePartition_WorkerCommands{WorkerCommands: &internalpb.WorkerCommandsPartitionId{}},
	}
	describe := func(partition *internalpb.TaskQueuePartition, onlyIfLoaded bool, versions *queuepb.TaskQueueVersionSelection) (proto.Message, error) {
		return client.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
			NamespaceId: id, TaskQueuePartition: partition, Versions: versions, OnlyIfLoaded: onlyIfLoaded,
		})
	}
	grant := func(partition *internalpb.TaskQueuePartition, build string) (proto.Message, error) {
		item := &matching.GrantEagerDispatchRequest_Item{Count: 1}
		if build != "" {
			item.Version = &deploymentspb.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: build}
		}
		return client.GrantEagerDispatch(ctx, &matching.GrantEagerDispatchRequest{
			NamespaceId: id, TaskQueuePartition: partition, Items: []*matching.GrantEagerDispatchRequest_Item{item},
		})
	}
	dispatch := func(queue *queuepb.TaskQueue, timeout time.Duration) (proto.Message, error) {
		call, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return client.DispatchNexusTask(call, &matching.DispatchNexusTaskRequest{
			NamespaceId: id, TaskQueue: queue, Request: &nexuspb.Request{
				Header: map[string]string{"test": "commands"},
				Variant: &nexuspb.Request_StartOperation{StartOperation: &nexuspb.StartOperationRequest{
					Service: "service", Operation: "operation", RequestId: "request",
				}},
			},
		})
	}
	outcome := func(label string, message proto.Message, err error) {
		t.Helper()
		if err != nil {
			message = status.Convert(err).Proto()
		}
		compare(label, message)
	}

	// Worker command partitions only have the default queue, and only for Nexus tasks.
	for label, versions := range map[string]*queuepb.TaskQueueVersionSelection{
		"build": {BuildIds: []string{"build"}}, "deployment": {BuildIds: []string{"fleet:current"}},
		"default": {AllActive: true, Unversioned: true},
	} {
		response, err := describe(commandPartition, false, versions)
		outcome("commands-describe-"+label, response, err)
	}
	response, err := grant(commandPartition, "current")
	outcome("commands-grant", response, err)
	plain := &queuepb.TaskQueue{Name: "commands-" + owner, Kind: commands}
	started := time.Now()
	response, err = dispatch(plain, 900*time.Millisecond)
	if elapsed := time.Since(started); elapsed < 500*time.Millisecond {
		t.Errorf("%s: worker command without a poller only waited %v", owner, elapsed)
	}
	outcome("commands-timeout", response, err)
	inspectCommand(t, ctx, client, id, plain, func() (proto.Message, error) { return dispatch(plain, 10*time.Second) }, outcome)

	probes := []*struct {
		label     string
		partition *internalpb.TaskQueuePartition
		unloads   bool
		request   func(*internalpb.TaskQueuePartition) (proto.Message, error)
		response  proto.Message
		err       error
	}{
		{label: "grant-other", partition: numbered(workflow, 5), unloads: true, request: func(p *internalpb.TaskQueuePartition) (proto.Message, error) { return grant(p, "other") }},
		{label: "grant-current", partition: numbered(workflow, 6), request: func(p *internalpb.TaskQueuePartition) (proto.Message, error) { return grant(p, "current") }},
		{label: "grant-unversioned", partition: numbered(workflow, 7), request: func(p *internalpb.TaskQueuePartition) (proto.Message, error) { return grant(p, "") }},
		{label: "nexus-current", partition: numbered(nexus, 5), request: func(*internalpb.TaskQueuePartition) (proto.Message, error) {
			return dispatch(&queuepb.TaskQueue{Name: "/_sys/" + family + "/5", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}, 2*time.Second)
		}},
		{label: "commands-current", partition: commandPartition, unloads: true, request: func(*internalpb.TaskQueuePartition) (proto.Message, error) {
			return dispatch(&queuepb.TaskQueue{Name: commandFamily, Kind: commands}, 2*time.Second)
		}},
	}
	var group sync.WaitGroup
	for _, probe := range probes {
		group.Go(func() {
			// Idle partitions unload after 8 seconds. A request while that happens may load it again.
			limit := 20 * time.Second
			if probe.unloads {
				limit = 40 * time.Second
			}
			if _, err := describe(probe.partition, false, &queuepb.TaskQueueVersionSelection{Unversioned: true}); err != nil {
				t.Errorf("%s %s: %v", owner, probe.label, err)
				return
			}
			started := time.Now()
			for time.Since(started) < limit {
				_, err := describe(probe.partition, true, &queuepb.TaskQueueVersionSelection{Unversioned: true})
				if status.Code(err) == codes.FailedPrecondition {
					t.Logf("%s %s: unloaded after %v", owner, probe.label, time.Since(started))
					if !probe.unloads {
						t.Errorf("%s: %s does not keep the partition loaded", owner, probe.label)
					}
					return
				}
				response, err := probe.request(probe.partition)
				if code := status.Code(err); code == codes.Unavailable || code == codes.Canceled {
					t.Logf("%s %s while unloading: %v", owner, probe.label, err)
				} else {
					probe.response, probe.err = response, err
				}
				time.Sleep(1300 * time.Millisecond) // Not a divisor of the idle time.
			}
			t.Logf("%s %s: loaded for %v", owner, probe.label, limit)
			if probe.unloads {
				t.Errorf("%s: %s keeps the partition loaded", owner, probe.label)
			}
		})
	}
	group.Wait()
	for _, probe := range probes {
		outcome("live-"+probe.label, probe.response, probe.err)
	}
}

// setCurrentVersion makes fleet:current the current version for workflow and Nexus tasks.
func setCurrentVersion(t *testing.T, ctx context.Context, client matching.MatchingServiceClient, id, name string) {
	t.Helper()
	now := timestamppb.Now()
	_, err := client.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
		NamespaceId: id, TaskQueue: name, DeploymentName: "fleet",
		TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_NEXUS},
		UpdateRoutingConfig: &deploymentpb.RoutingConfig{
			RevisionNumber: 1, CurrentVersionChangedTime: now,
			CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: "current"},
		},
		UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{
			"current": {RevisionNumber: 1, Status: enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, UpdateTime: now},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
}

// inspectWaitingTask checks that a stored task without a poller does not keep its partition loaded.
// The task is stored in the default queue and moved to the queue of the current version, again after
// each attempt to forward it. describe.yaml makes these attempts much shorter than the idle time.
func inspectWaitingTask(t *testing.T, ctx context.Context, client matching.MatchingServiceClient, owner, id string, compare func(string, proto.Message)) {
	t.Helper()
	// The number of calls depends on timing.
	t.Setenv("MATCHING_TRACE_DIR", "")
	family := "waiting-" + owner
	setCurrentVersion(t, ctx, client, id, family)
	_, err := client.AddWorkflowTask(ctx, &matching.AddWorkflowTaskRequest{
		NamespaceId: id, ScheduledEventId: 2,
		TaskQueue: &queuepb.TaskQueue{Name: "/_sys/" + family + "/5", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		Execution: &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
	})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	describe := func(onlyIfLoaded bool) (*matching.DescribeTaskQueuePartitionResponse, error) {
		response, err := client.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
			NamespaceId: id, OnlyIfLoaded: onlyIfLoaded, ReportStats: true,
			TaskQueuePartition: &internalpb.TaskQueuePartition{
				TaskQueue: family, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				PartitionId: &internalpb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 5},
			},
			// The task counts for the current version.
			Versions: &queuepb.TaskQueueVersionSelection{BuildIds: []string{"fleet:current"}},
		})
		for _, version := range response.GetVersionsInfoInternal() {
			info := version.GetPhysicalTaskQueueInfo()
			info.TaskQueueStats = &queuepb.TaskQueueStats{ApproximateBacklogCount: info.GetTaskQueueStats().GetApproximateBacklogCount()}
			info.TaskQueueStatsByPriorityKey = nil
		}
		return response, err
	}
	hasTask := func(response *matching.DescribeTaskQueuePartitionResponse) bool {
		info := response.GetVersionsInfoInternal()["fleet:current"].GetPhysicalTaskQueueInfo()
		return info.GetTaskQueueStats().GetApproximateBacklogCount() == 1
	}
	loaded, err := describe(true)
	if err != nil {
		t.Fatal(err)
	}
	if !hasTask(loaded) {
		t.Errorf("%s: waiting task is not counted for the current version: %v", owner, loaded)
	}
	compare("waiting-loaded", loaded)
	for {
		if _, err = describe(true); status.Code(err) == codes.FailedPrecondition {
			t.Logf("%s waiting task: partition unloaded after %v", owner, time.Since(started))
			break
		}
		if time.Since(started) > 30*time.Second {
			t.Errorf("%s: a waiting task keeps the partition loaded", owner)
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	compare("waiting-unloaded", status.Convert(err).Proto())
	// The task must still be there when the partition is loaded again.
	reloaded, err := describe(false)
	for deadline := time.Now().Add(5 * time.Second); (err != nil || !hasTask(reloaded)) && time.Now().Before(deadline); {
		time.Sleep(300 * time.Millisecond)
		reloaded, err = describe(false)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !hasTask(reloaded) {
		t.Errorf("%s: lost the waiting task: %v", owner, reloaded)
	}
	compare("waiting-reloaded", reloaded)
}

// inspectCommand sends a worker command to a versioned worker, whose version is not used.
func inspectCommand(t *testing.T, ctx context.Context, client matching.MatchingServiceClient, id string, queue *queuepb.TaskQueue, dispatch func() (proto.Message, error), outcome func(string, proto.Message, error)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	type result struct {
		response proto.Message
		err      error
	}
	answer := make(chan result, 1)
	go func() {
		response, err := dispatch()
		answer <- result{response, err}
	}()
	poll, err := client.PollNexusTaskQueue(ctx, &matching.PollNexusTaskQueueRequest{
		NamespaceId: id, PollerId: uuid.NewString(), Request: &wf.PollNexusTaskQueueRequest{
			Identity: "commands", TaskQueue: queue, DeploymentOptions: &deploymentpb.WorkerDeploymentOptions{
				DeploymentName: "fleet", BuildId: "worker", WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var token tokenpb.NexusTask
	if err := proto.Unmarshal(poll.GetResponse().GetTaskToken(), &token); err != nil {
		t.Fatal(err)
	}
	if token.TaskQueue != queue.Name || token.TaskQueueKind != queue.Kind || token.TaskId == "" {
		t.Errorf("worker command token: %v", &token)
	}
	outcome("commands-polled", poll.GetResponse().GetRequest().GetStartOperation(), nil)
	completed, err := client.RespondNexusTaskCompleted(ctx, &matching.RespondNexusTaskCompletedRequest{
		NamespaceId: id, TaskQueue: queue, TaskId: token.TaskId, Request: &wf.RespondNexusTaskCompletedRequest{
			Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: &nexuspb.StartOperationResponse{
				Variant: &nexuspb.StartOperationResponse_AsyncSuccess{AsyncSuccess: &nexuspb.StartOperationResponse_Async{OperationToken: "token"}},
			}}},
		},
	})
	outcome("commands-completed", completed, err)
	got := <-answer
	outcome("commands-answer", got.response, got.err)
}

func inspectTransfer(t *testing.T, ctx context.Context, servers *cluster.Cluster, frontend admin.AdminServiceClient, direct *grpc.ClientConn, namespace, id string, compare func(string, proto.Message)) {
	t.Helper()
	const primary, second = "127.0.0.1:7235", "127.0.0.1:7335"
	peer, err := servers.StartMatchingPeer(cluster.Go)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Kill()
	conn, err := grpc.NewClient(second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	t.Setenv("MATCHING_TRACE_DIR", "")
	survivor, departing := matching.NewMatchingServiceClient(direct), matching.NewMatchingServiceClient(conn)
	wait := func(label string, ready func(context.Context) bool) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		for !ready(deadline) {
			select {
			case <-deadline.Done():
				t.Fatalf("timeout: %s", label)
			case <-time.After(300 * time.Millisecond):
			}
		}
	}
	members := func(ctx context.Context, count int32) bool {
		response, err := frontend.DescribeCluster(ctx, &admin.DescribeClusterRequest{})
		if err == nil {
			for _, ring := range response.GetMembershipInfo().GetRings() {
				if ring.Role == "matching" && ring.MemberCount == count {
					return true
				}
			}
		}
		return false
	}
	var name string
	routes := func(ctx context.Context, client matching.MatchingServiceClient, host string) bool {
		key := id + ":" + name + ":1"
		response, err := client.ListTaskQueuePartitions(ctx, &matching.ListTaskQueuePartitionsRequest{
			Namespace: namespace, NamespaceId: id, TaskQueue: &queuepb.TaskQueue{Name: key},
		})
		parts := response.GetWorkflowTaskQueuePartitions()
		return err == nil && len(parts) == 2 && parts[0].Key == key && parts[0].OwnerHostName == host
	}
	wait("two resolvers agree on departing root", func(ctx context.Context) bool {
		name = "transfer-" + uuid.NewString()
		return members(ctx, 2) && routes(ctx, survivor, second) && routes(ctx, departing, second)
	})
	partition := &internalpb.TaskQueuePartition{TaskQueue: name, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}
	versions := &queuepb.TaskQueueVersionSelection{Unversioned: true}
	request := &matching.DescribeTaskQueuePartitionRequest{NamespaceId: id, TaskQueuePartition: partition, Versions: versions, OnlyIfLoaded: true, ReportStats: true}
	load := func(ctx context.Context) bool {
		_, err := frontend.DescribeTaskQueuePartition(ctx, &admin.DescribeTaskQueuePartitionRequest{Namespace: namespace, TaskQueuePartition: partition, BuildIds: versions})
		return err == nil
	}
	wait("frontend load", load)
	_, err = survivor.DescribeTaskQueuePartition(ctx, request)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unexpected non-owner response: %v", err)
	}
	compare("transfer-non-owner", status.Convert(err).Proto())
	_, err = departing.AddWorkflowTask(ctx, &matching.AddWorkflowTaskRequest{
		NamespaceId: id, TaskQueue: &queuepb.TaskQueue{Name: name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}, ScheduledEventId: 2,
		Execution: &commonpb.WorkflowExecution{WorkflowId: uuid.NewString(), RunId: uuid.NewString()},
	})
	if err != nil {
		t.Fatal(err)
	}
	inspect := func(client matching.MatchingServiceClient, label string) {
		t.Helper()
		response, err := client.DescribeTaskQueuePartition(ctx, request)
		if err != nil || response.GetVersionsInfoInternal()[""] == nil {
			t.Fatalf("%s: %v %v", label, response, err)
		}
		info := response.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo()
		if label == "before" && info.GetTaskQueueStats().GetApproximateBacklogCount() != 1 {
			t.Fatalf("missing task before transfer: %v", response)
		}
		normalizeDescribeStats(info.TaskQueueStats)
		for _, stats := range info.TaskQueueStatsByPriorityKey {
			normalizeDescribeStats(stats)
		}
		compare("transfer-"+label, response)
	}
	stored := func() string {
		t.Helper()
		key := strings.ReplaceAll(id, "-", "") + hex.EncodeToString([]byte(name)) + "01"
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ON_ERROR_STOP=1", "-v", "key="+key)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(`SELECT task_id, encode(data,'hex') FROM tasks WHERE task_queue_id=decode(:'key','hex')
UNION ALL SELECT task_id, encode(data,'hex') FROM tasks_v2 WHERE task_queue_id=decode(:'key','hex');`)
		out, err := cmd.CombinedOutput()
		if err != nil || strings.Count(string(out), "\n") != 1 || !strings.Contains(string(out), "|") {
			t.Fatalf("expected one persisted task: %s %v", out, err)
		}
		return string(out)
	}
	time.Sleep(2 * time.Second)
	inspect(departing, "before")
	before := stored()
	peer.Kill()
	wait("survivor owns root", func(ctx context.Context) bool {
		return members(ctx, 1) && routes(ctx, survivor, primary) && load(ctx)
	})
	inspect(survivor, "after")
	if stored() != before {
		t.Fatal("persisted task changed during takeover")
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
