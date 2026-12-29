package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	queuepb "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	internalpb "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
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
		inspectTransfer(t, ctx, servers, admin.NewAdminServiceClient(conn), direct, namespace, id, compare)
		check(direct.Close())
	}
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
