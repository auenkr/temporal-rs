package main

import (
	"context"
	"slices"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/adminservice/v1"
	clusterspb "go.temporal.io/server/api/cluster/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type adminTarget struct {
	// A namespace with standalone executions, and one with a closed workflow.
	standalone, namespace, namespaceID string
	execution                          *commonpb.WorkflowExecution
}

// answers sends requests that change nothing, or whose changes do not show in later answers, so that both
// frontends must answer the same. Only times and counts that differ from call to call are removed.
func (t *adminTarget) answers(ctx context.Context, svc adminservice.AdminServiceClient) ([]standaloneAnswer, error) {
	var answers []standaloneAnswer
	add := func(name string, resp proto.Message, err error) {
		answers = append(answers, standaloneAnswer{name, resp, err})
	}
	ns, valid := t.namespace, t.execution
	for _, cluster := range []string{"", "other"} {
		messages, err := svc.GetReplicationMessages(ctx, &adminservice.GetReplicationMessagesRequest{ClusterName: cluster})
		add("replication messages "+cluster, messages, err)
	}
	synced, err := svc.SyncWorkflowState(ctx, &adminservice.SyncWorkflowStateRequest{NamespaceId: t.namespaceID})
	add("sync without execution", synced, err)
	missing := &commonpb.WorkflowExecution{WorkflowId: "missing", RunId: valid.GetRunId()}

	for _, name := range []string{"", "missing"} {
		resp, err := svc.DescribeCluster(ctx, &adminservice.DescribeClusterRequest{ClusterName: name})
		if err == nil {
			slices.Sort(resp.GetMembershipInfo().GetReachableMembers())
			for _, ring := range resp.GetMembershipInfo().GetRings() {
				slices.SortFunc(ring.GetMembers(), func(a, b *clusterspb.HostInfo) int { return strings.Compare(a.GetIdentity(), b.GetIdentity()) })
			}
		}
		add("describe cluster "+name, resp, err)
	}
	clusters, err := svc.ListClusters(ctx, &adminservice.ListClustersRequest{})
	add("list clusters", clusters, err)

	history := enumsspb.CLUSTER_MEMBER_ROLE_HISTORY
	for name, req := range map[string]*adminservice.ListClusterMembersRequest{
		"history":     {Role: history},
		"recent":      {Role: history, LastHeartbeatWithin: durationpb.New(60e9)},
		"address":     {Role: history, RpcAddress: "192.0.2.1"},
		"bad address": {Role: history, RpcAddress: "nowhere"},
		"host":        {Role: history, HostId: valid.GetRunId()},
		"bad host":    {Role: history, HostId: "x"},
		"long host":   {Role: history, HostId: strings.Repeat("x", 36)},
		"role":        {Role: 77},
	} {
		resp, err := svc.ListClusterMembers(ctx, req)
		for _, member := range resp.GetActiveMembers() {
			member.LastHeartbitTime, member.RecordExpiryTime = nil, nil
		}
		add("list members by "+name, resp, err)
	}

	for name, req := range map[string]*adminservice.GetNamespaceRequest{
		"name":         {Attributes: &adminservice.GetNamespaceRequest_Namespace{Namespace: ns}},
		"ID":           {Attributes: &adminservice.GetNamespaceRequest_Id{Id: t.namespaceID}},
		"missing name": {Attributes: &adminservice.GetNamespaceRequest_Namespace{Namespace: "missing"}},
		"missing ID":   {Attributes: &adminservice.GetNamespaceRequest_Id{Id: missing.GetRunId()}},
		"empty name":   {Attributes: &adminservice.GetNamespaceRequest_Namespace{}},
		"nothing":      {},
	} {
		resp, err := svc.GetNamespace(ctx, req)
		add("get namespace by "+name, resp, err)
	}

	for _, name := range []string{ns, "", "missing"} {
		attributes, err := svc.GetSearchAttributes(ctx, &adminservice.GetSearchAttributesRequest{Namespace: name})
		add("get search attributes of "+name, attributes, err)
	}
	added, err := svc.AddSearchAttributes(ctx, &adminservice.AddSearchAttributesRequest{Namespace: ns})
	add("add no search attributes", added, err)
	removed, err := svc.RemoveSearchAttributes(ctx, &adminservice.RemoveSearchAttributesRequest{Namespace: ns, SearchAttributes: []string{"Missing"}})
	add("remove a missing search attribute", removed, err)

	for name, execution := range map[string]*commonpb.WorkflowExecution{
		"valid": valid, "missing": missing, "nil": nil, "empty": {}, "bad run": {WorkflowId: "w", RunId: "x"},
	} {
		for _, archetype := range []string{"", "workflow.workflow", "scheduler.scheduler", "unknown"} {
			state, err := svc.DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: ns, Execution: execution, Archetype: archetype})
			add("describe mutable state "+name+" "+archetype, state, err)
		}
		raw, err := svc.GetWorkflowExecutionRawHistory(ctx, &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: t.namespaceID, Execution: execution, StartEventId: 1, EndEventId: 100, MaximumPageSize: 10})
		add("raw history "+name, raw, err)
		for _, start := range []int64{0, 1} {
			for _, size := range []int32{0, 10} {
				raw, err := svc.GetWorkflowExecutionRawHistoryV2(ctx, &adminservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: t.namespaceID, Execution: execution, StartEventId: start, MaximumPageSize: size})
				add("raw history v2 "+name+" "+string(rune('0'+start))+" "+string(rune('0'+size/10)), raw, err)
			}
		}
		if name == "valid" {
			continue // These would change the workflow.
		}
		rebuilt, err := svc.RebuildMutableState(ctx, &adminservice.RebuildMutableStateRequest{Namespace: ns, Execution: execution})
		add("rebuild "+name, rebuilt, err)
		refreshed, err := svc.RefreshWorkflowTasks(ctx, &adminservice.RefreshWorkflowTasksRequest{NamespaceId: t.namespaceID, Execution: execution})
		add("refresh "+name, refreshed, err)
		deleted, err := svc.DeleteWorkflowExecution(ctx, &adminservice.DeleteWorkflowExecutionRequest{Namespace: ns, Execution: execution})
		add("delete "+name, deleted, err)
		replicated, err := svc.GenerateLastHistoryReplicationTasks(ctx, &adminservice.GenerateLastHistoryReplicationTasksRequest{Namespace: ns, Execution: execution})
		add("replicate "+name, replicated, err)
		reapplied, err := svc.ReapplyEvents(ctx, &adminservice.ReapplyEventsRequest{NamespaceId: t.namespaceID, WorkflowExecution: execution})
		add("reapply "+name, reapplied, err)
	}
	for name, req := range map[string]*adminservice.DeleteWorkflowExecutionRequest{
		"no namespace": {Execution: missing},
		"two":          {Namespace: ns, NamespaceId: missing.GetRunId(), Execution: missing},
		"only ID":      {NamespaceId: t.namespaceID, Execution: missing},
	} {
		deleted, err := svc.DeleteWorkflowExecution(ctx, req)
		add("delete with "+name, deleted, err)
	}

	shardResponse, err := renewedShard(ctx, svc)
	if err != nil {
		return nil, err
	}
	shardResponse.ShardInfo.UpdateTime, shardResponse.ShardInfo.QueueStates = nil, nil
	add("get shard b", shardResponse, nil)
	for _, shard := range []int32{0, 1 << 20} {
		resp, err := svc.GetShard(ctx, &adminservice.GetShardRequest{ShardId: shard})
		if info := resp.GetShardInfo(); info != nil {
			info.UpdateTime, info.QueueStates = nil, nil
		}
		add("get shard "+string(rune('a'+shard%26)), resp, err)
	}
	for name, req := range map[string]*adminservice.ListHistoryTasksRequest{
		"no range": {ShardId: 1, Category: 1},
		"nothing": {ShardId: 1, Category: 1, BatchSize: 10, TaskRange: &historyspb.TaskRange{
			InclusiveMinTaskKey: &historyspb.TaskKey{TaskId: 1 << 61, FireTime: &timestamppb.Timestamp{}},
			ExclusiveMaxTaskKey: &historyspb.TaskKey{TaskId: 1 << 62, FireTime: &timestamppb.Timestamp{}},
		}},
		"category": {ShardId: 1, Category: 99, TaskRange: &historyspb.TaskRange{}},
	} {
		resp, err := svc.ListHistoryTasks(ctx, req)
		add("list history tasks with "+name, resp, err)
	}
	for name, req := range map[string]*adminservice.DescribeHistoryHostRequest{
		"shard":    {ShardId: 1},
		"workflow": {Namespace: ns, WorkflowExecution: valid},
		"nothing":  {},
		"two":      {ShardId: 1, HostAddress: "a"},
	} {
		resp, err := svc.DescribeHistoryHost(ctx, req)
		if err == nil {
			slices.Sort(resp.ShardIds)
			resp.NamespaceCache = nil
		}
		add("describe history host by "+name, resp, err)
	}

	messages, err := svc.GetNamespaceReplicationMessages(ctx, &adminservice.GetNamespaceReplicationMessagesRequest{ClusterName: "other", LastRetrievedMessageId: -1, LastProcessedMessageId: -1})
	add("namespace replication without ack", messages, err)
	for _, kind := range []enumsspb.DeadLetterQueueType{enumsspb.DEAD_LETTER_QUEUE_TYPE_UNSPECIFIED, enumsspb.DEAD_LETTER_QUEUE_TYPE_NAMESPACE} {
		page, err := svc.GetDLQMessages(ctx, &adminservice.GetDLQMessagesRequest{Type: kind})
		add("read DLQ "+kind.String(), page, err)
	}
	purged, err := svc.PurgeDLQMessages(ctx, &adminservice.PurgeDLQMessagesRequest{})
	add("purge without DLQ type", purged, err)
	merged, err := svc.MergeDLQMessages(ctx, &adminservice.MergeDLQMessagesRequest{})
	add("merge without DLQ type", merged, err)
	noTasks, err := svc.GetDLQReplicationMessages(ctx, &adminservice.GetDLQReplicationMessagesRequest{})
	add("no DLQ messages", noTasks, err)
	dlq, err := svc.GetDLQTasks(ctx, &adminservice.GetDLQTasksRequest{PageSize: 10, DlqKey: &commonspb.HistoryDLQKey{TaskCategory: 1, SourceCluster: "missing", TargetCluster: "missing"}})
	add("missing DLQ", dlq, err)
	noKey, err := svc.GetDLQTasks(ctx, &adminservice.GetDLQTasksRequest{PageSize: 10})
	add("DLQ without key", noKey, err)
	for _, size := range []int32{0, 10} {
		queues, err := svc.ListQueues(ctx, &adminservice.ListQueuesRequest{QueueType: 2, PageSize: size})
		add("list queues "+string(rune('0'+size/10)), queues, err)
	}
	tasks, err := svc.AddTasks(ctx, &adminservice.AddTasksRequest{ShardId: 1})
	add("add no tasks", tasks, err)

	for name, req := range map[string]*adminservice.GetTaskQueueTasksRequest{
		// The activity that Rust started was terminated, but its task stays in the database.
		"classic": {Namespace: t.standalone, TaskQueue: "standalone-reads", TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, MaxTaskId: 1 << 62, BatchSize: 10},
		"fair":    {Namespace: t.standalone, TaskQueue: "standalone-reads", TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, MinPass: 1, BatchSize: 10},
		"empty":   {Namespace: ns, TaskQueue: "unused", TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW, MaxTaskId: 1 << 62, BatchSize: 10},
		"missing": {Namespace: "missing", TaskQueue: "unused"},
	} {
		resp, err := svc.GetTaskQueueTasks(ctx, req)
		add("task queue tasks "+name, resp, err)
	}
	for _, name := range []string{ns, "", "missing"} {
		partition := &taskqueuespb.TaskQueuePartition{TaskQueue: "admin", TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}
		described, err := svc.DescribeTaskQueuePartition(ctx, &adminservice.DescribeTaskQueuePartitionRequest{Namespace: name, TaskQueuePartition: partition})
		for _, version := range described.GetVersionsInfoInternal() {
			// Loading takes a new lease of the task IDs.
			for _, status := range version.GetPhysicalTaskQueueInfo().GetInternalTaskQueueStatus() {
				status.ReadLevel, status.AckLevel, status.TaskIdBlock, status.MaxReadLevel = 0, 0, nil, 0
				status.FairReadLevel, status.FairAckLevel, status.FairMaxReadLevel = nil, nil, nil
			}
		}
		add("describe partition of "+name, described, err)
		data, err := svc.GetTaskQueueUserData(ctx, &adminservice.GetTaskQueueUserDataRequest{Namespace: name, TaskQueue: "admin", TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW})
		add("user data of "+name, data, err)
		unloaded, err := svc.ForceUnloadTaskQueuePartition(ctx, &adminservice.ForceUnloadTaskQueuePartitionRequest{Namespace: name, TaskQueuePartition: partition})
		add("unload partition of "+name, unloaded, err)
	}

	for name, query := range map[string]string{"all": "", "ID": "WorkflowId = '" + valid.GetWorkflowId() + "'", "bad": "no query"} {
		for _, namespace := range []string{ns, "missing"} {
			listed, err := svc.ListExecutions(ctx, &adminservice.ListExecutionsRequest{Namespace: namespace, Query: query, PageSize: 10})
			add("list "+name+" in "+namespace, listed, err)
			counted, err := svc.CountExecutions(ctx, &adminservice.CountExecutionsRequest{Namespace: namespace, Query: query})
			add("count "+name+" in "+namespace, counted, err)
		}
	}
	return answers, nil
}
