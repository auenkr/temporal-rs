package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	server "go.temporal.io/server/api/enums/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func adminDLQReplication(ctx context.Context, local *restoreCluster, ns string, run *commonpb.WorkflowExecution, id int64, event *history.HistoryEvent) error {
	info := &replication.ReplicationTaskInfo{
		NamespaceId: ns, WorkflowId: run.WorkflowId, RunId: run.RunId, TaskId: id,
		TaskType: server.TASK_TYPE_REPLICATION_HISTORY, Version: event.Version, FirstEventId: event.EventId, NextEventId: event.EventId + 1,
	}
	resp, err := admin.NewAdminServiceClient(local.conn).GetDLQReplicationMessages(ctx, &admin.GetDLQReplicationMessagesRequest{TaskInfos: []*replication.ReplicationTaskInfo{info}})
	if err != nil || len(resp.GetReplicationTasks()) != 1 || resp.ReplicationTasks[0].SourceTaskId != id {
		return fmt.Errorf("DLQ replication task %d: %v, %v", id, resp, err)
	}
	attrs := resp.ReplicationTasks[0].GetHistoryTaskAttributes()
	if attrs.GetNamespaceId() != ns || attrs.WorkflowId != run.WorkflowId || attrs.RunId != run.RunId {
		return fmt.Errorf("DLQ replication identity: %v", attrs)
	}
	blobs := attrs.EventsBatches
	if attrs.Events != nil {
		blobs = []*commonpb.DataBlob{attrs.Events}
	}
	var batch history.History
	if len(blobs) != 1 || proto.Unmarshal(blobs[0].Data, &batch) != nil || len(batch.Events) != 1 || !proto.Equal(batch.Events[0], event) {
		return fmt.Errorf("DLQ replication event mismatch for task %d", id)
	}
	fmt.Printf("Admin DLQ replication task=%d exact event=%d\n", id, event.EventId)
	return nil
}

type adminDLQFixture struct {
	*workerCluster
	factory *sql.Factory
	queue   persistence.NamespaceReplicationQueue
	attrs   *replication.NamespaceTaskAttributes
	saved   string
}

func withAdminDLQ(ctx context.Context, local *restoreCluster, ns *admin.GetNamespaceResponse, run func(context.Context, adminDLQFixture) error) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || local.name != "active" || os.Getenv("SQL_PLUGIN") != "postgres12" {
		return fmt.Errorf("DLQ fixture requires disposable Actions PostgreSQL")
	}
	serializer := serialization.NewSerializer()
	factory := sql.NewFactory(config.SQL{
		PluginName: "postgres12", DatabaseName: "global_active", User: os.Getenv("SQL_USER"), Password: os.Getenv("SQL_PASSWORD"),
		ConnectAddr: net.JoinHostPort(os.Getenv("SQL_HOST"), os.Getenv("SQL_PORT")), ConnectProtocol: "tcp", MaxConns: 2, MaxIdleConns: 2,
	}, resolver.NewNoopResolver(), local.name, log.NewNoopLogger(), metrics.NoopMetricsHandler, serializer)
	defer factory.Close()
	legacy, err := factory.NewQueue(persistence.NamespaceReplicationQueueType)
	if err != nil {
		return err
	}
	queue, err := persistence.NewNamespaceReplicationQueue(legacy, serializer, local.name, metrics.NoopMetricsHandler, log.NewNoopLogger())
	if err != nil {
		return err
	}
	defer queue.Close()
	db := &workerCluster{restoreCluster: local}
	saved, err := db.saveAcks(ctx, deadQueue)
	if err != nil || saved == "" {
		return fmt.Errorf("save namespace DLQ metadata: %v", err)
	}
	attrs := &replication.NamespaceTaskAttributes{
		NamespaceOperation: server.NAMESPACE_OPERATION_UPDATE, Id: ns.Info.Id, Info: ns.Info, Config: ns.Config,
		ReplicationConfig: ns.ReplicationConfig, ConfigVersion: ns.ConfigVersion, FailoverVersion: ns.FailoverVersion, FailoverHistory: ns.FailoverHistory,
	}
	return run(ctx, adminDLQFixture{db, factory, queue, attrs, saved})
}

func (fixture adminDLQFixture) seed(ctx context.Context, count int, marker string) error {
	attrs := proto.Clone(fixture.attrs).(*replication.NamespaceTaskAttributes)
	if marker != "" {
		attrs.Info.Description = marker
	}
	var ids []int64
	for index := range count {
		var observation persistence.NamespaceReplicationDLQWriteObservation
		write := persistence.WithNamespaceReplicationDLQWriteObservation(ctx, &observation)
		if err := fixture.queue.PublishToDLQ(write, &replication.ReplicationTask{
			TaskType: server.REPLICATION_TASK_TYPE_NAMESPACE_TASK, Attributes: &replication.ReplicationTask_NamespaceTaskAttributes{NamespaceTaskAttributes: attrs},
		}); err != nil {
			return err
		}
		if observation.MessageID == nil || *observation.MessageID != int64(index) {
			return fmt.Errorf("unexpected Go enqueue ID at index %d: %v", index, observation.MessageID)
		}
		ids = append(ids, *observation.MessageID)
	}
	fmt.Printf("Admin namespace Go PublishToDLQ refill=%t assigned=%v\n", marker != "", ids)
	return nil
}

func adminDLQPositives(ctx context.Context, local *restoreCluster, ns *admin.GetNamespaceResponse, phase string) error {
	return withAdminDLQ(ctx, local, ns, func(ctx context.Context, fixture adminDLQFixture) error {
		return fixture.positives(ctx, phase)
	})
}

func (fixture adminDLQFixture) positives(ctx context.Context, phase string) error {
	client := admin.NewAdminServiceClient(fixture.conn)
	check := func(want string, expectedAck int64) error {
		ids, ack, err := fixture.stored(ctx)
		if err != nil || ids != want || ack != expectedAck {
			return fmt.Errorf("namespace DLQ rows %q ack %d want %q ack %d: %v", ids, ack, want, expectedAck, err)
		}
		fmt.Printf("%s Admin namespace DLQ rows=%q ack=%d\n", phase, ids, ack)
		return nil
	}
	if err := check("", noAck); err != nil {
		return err
	}
	if err := fixture.seed(ctx, 3, ""); err != nil {
		return err
	}
	if err := check("0,1,2", noAck); err != nil {
		return err
	}
	const kind = server.DEAD_LETTER_QUEUE_TYPE_NAMESPACE
	merged, err := client.MergeDLQMessages(ctx, &admin.MergeDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 1, MaximumPageSize: 10})
	if err != nil || len(merged.GetNextPageToken()) != 0 {
		return fmt.Errorf("namespace merge: %v, %v", merged, err)
	}
	mergeAck, purgeAck := int64(1), int64(1)
	if phase == "rust" {
		mergeAck, purgeAck = noAck, 2
	}
	if err := check("2", mergeAck); err != nil {
		return err
	}
	if _, err := client.PurgeDLQMessages(ctx, &admin.PurgeDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 2}); err != nil {
		return err
	}
	if err := check("", purgeAck); err != nil {
		return err
	}
	if err := fixture.restoreAcks(ctx, deadQueue, fixture.saved); err != nil {
		return err
	}
	queues, err := fixture.factory.NewQueueV2()
	if err != nil {
		return err
	}
	manager := persistence.NewHistoryTaskQueueManager(queues, serialization.NewSerializer())
	for _, operation := range []string{"purge", "merge", "cancel"} {
		if err := adminDLQJob(ctx, fixture.restoreCluster, manager, fixture.attrs.Id, operation); err != nil {
			return fmt.Errorf("%s: %w", operation, err)
		}
	}
	return nil
}

// On a quiescent fixture only, inventory the hidden prefix separately from
// the fresh Admin listing. Never use this inventory to decide what to apply.
func (fixture adminDLQFixture) auditRefill(ctx context.Context, visible, stored []*replication.ReplicationTask) error {
	_, ack, err := fixture.stored(ctx)
	if err != nil {
		return err
	}
	var inventory []*replication.ReplicationTask
	var token []byte
	for {
		tasks, next, err := fixture.queue.GetMessagesFromDLQ(ctx, noAck, ack, 1, token)
		if err != nil {
			return err
		}
		inventory = append(inventory, tasks...)
		if len(next) == 0 {
			break
		}
		if len(tasks) != 1 || len(inventory) > len(stored) {
			return fmt.Errorf("hidden pagination failed to advance at ack %d", ack)
		}
		token = next
	}
	for _, task := range inventory {
		if task.SourceTaskId > ack {
			return fmt.Errorf("ID %d above hidden bound %d", task.SourceTaskId, ack)
		}
	}
	inventory = append(inventory, visible...)
	if len(inventory) != len(stored) {
		return fmt.Errorf("inventory size %d, stored %d", len(inventory), len(stored))
	}
	for i, task := range inventory {
		if !proto.Equal(task, stored[i]) {
			return fmt.Errorf("inventory gap, duplicate or changed payload at index %d", i)
		}
	}
	return nil
}

func adminDLQHandoffs(ctx context.Context, fixture adminDLQFixture) error {
	const kind = server.DEAD_LETTER_QUEUE_TYPE_NAMESPACE
	diagnostic, err := os.ReadFile("scripts/namespace-dlq-visibility.sql")
	if err != nil {
		return err
	}
	const snapshot = `SELECT version, data_encoding, encode(data,'hex'), message_id, message_encoding, encode(message_payload,'hex')
FROM queue_metadata JOIN queue USING (queue_type) WHERE queue_type = -1 ORDER BY message_id`
	for _, test := range []struct {
		operation string
		order     [3]string
	}{
		{"merge", [3]string{"go", "go", "go"}},
		{"purge", [3]string{"go", "go", "go"}},
		{"merge", [3]string{"go", "rust", "go"}},
		{"purge", [3]string{"go", "rust", "go"}},
		{"merge", [3]string{"rust", "go", "rust"}},
		{"purge", [3]string{"rust", "go", "rust"}},
	} {
		ids, ack, err := fixture.stored(ctx)
		if err != nil || ids != "" || ack != noAck {
			return fmt.Errorf("expected fresh DLQ, rows=%q ack=%d: %v", ids, ack, err)
		}
		marker := "refill-" + uuid.NewString()
		var original string
		var cursor, preDrain []byte
		for index, owner := range test.order {
			label := fmt.Sprintf("dlq-%s-%s-%s-%d", test.operation, test.order[0], test.order[1], index)
			binary := os.Getenv("GO_SERVER")
			if owner == "rust" {
				binary = os.Getenv("RUST_SERVER")
			}
			if err := fixture.restoreCluster.swap(ctx, binary, label); err != nil {
				return err
			}
			window := func(begin bool) error {
				return adminWindow("admin_remote/"+label, owner, fixture.frontend.Process.Pid, fixture.config, begin)
			}
			if err := window(true); err != nil {
				return err
			}
			client := admin.NewAdminServiceClient(fixture.conn)
			if index == 0 {
				if err := fixture.seed(ctx, 2, ""); err != nil {
					return err
				}
				before, readErr := client.GetDLQMessages(ctx, &admin.GetDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 2, MaximumPageSize: 1})
				if readErr != nil || len(before.GetReplicationTasks()) != 1 || before.ReplicationTasks[0].SourceTaskId != 0 || len(before.NextPageToken) != 8 {
					return fmt.Errorf("%s pre-drain page: %v, %v", label, before, readErr)
				}
				preDrain = before.NextPageToken
				if test.operation == "purge" {
					_, err = client.PurgeDLQMessages(ctx, &admin.PurgeDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 1})
				} else {
					_, err = client.MergeDLQMessages(ctx, &admin.MergeDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 1, MaximumPageSize: 10})
				}
				if err != nil {
					return err
				}
				if owner == "go" || test.operation == "purge" {
					ack = 1
				}
				rows, storedAck, err := fixture.stored(ctx)
				if err != nil || rows != "" || storedAck != ack {
					return fmt.Errorf("%s after drain rows=%q ack=%d: %v", label, rows, storedAck, err)
				}
				if err := fixture.seed(ctx, 3, marker); err != nil {
					return err
				}
				original, err = fixture.sql(ctx, snapshot)
				if err != nil || original == "" {
					return fmt.Errorf("%s missing refill snapshot: %v", label, err)
				}
			}
			// Negative control. The saved token names the old ID 0, so it skips
			// the new ID 0 even though its payload belongs to a different refill.
			stale, err := client.GetDLQMessages(ctx, &admin.GetDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 2, MaximumPageSize: 10, NextPageToken: preDrain})
			if err != nil || len(stale.GetReplicationTasks()) != 2 || len(stale.NextPageToken) != 0 {
				return fmt.Errorf("%s pre-drain cursor on refill: %v, %v", label, stale, err)
			}
			// A rejected cursor must leave the same refill available for a corrected read.
			bad := []byte{0, 17, 255}
			_, err = client.GetDLQMessages(ctx, &admin.GetDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 2, MaximumPageSize: 1, NextPageToken: bad})
			if status.Code(err) != codes.Internal || status.Convert(err).Message() != fmt.Sprintf("invalid next page token %v", bad) {
				return fmt.Errorf("%s %s malformed refill cursor: %v", label, owner, err)
			}
			page, err := client.GetDLQMessages(ctx, &admin.GetDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 2, MaximumPageSize: 10})
			if err != nil || int64(len(page.GetReplicationTasks())) != 2-ack || len(page.NextPageToken) != 0 {
				return fmt.Errorf("%s %s refill page: %v, %v", label, owner, page, err)
			}
			// Resume the first owner's page on each replacement, including the
			// empty continuation when only ID 2 was visible above the ack.
			if index == 0 {
				first, err := client.GetDLQMessages(ctx, &admin.GetDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 2, MaximumPageSize: 1})
				if err != nil || len(first.GetReplicationTasks()) != 1 || !proto.Equal(first.ReplicationTasks[0], page.ReplicationTasks[0]) || len(first.NextPageToken) != 8 {
					return fmt.Errorf("%s first refill page: %v, %v", label, first, err)
				}
				cursor = first.NextPageToken
			} else {
				rest, err := client.GetDLQMessages(ctx, &admin.GetDLQMessagesRequest{Type: kind, InclusiveEndMessageId: 2, MaximumPageSize: 10, NextPageToken: cursor})
				if err != nil || len(rest.GetReplicationTasks()) != len(page.ReplicationTasks)-1 || len(rest.NextPageToken) != 0 {
					return fmt.Errorf("%s resumed refill page: %v, %v", label, rest, err)
				}
				for i, task := range rest.ReplicationTasks {
					if !proto.Equal(task, page.ReplicationTasks[i+1]) {
						return fmt.Errorf("%s unexpected resumed task at %d", label, i)
					}
				}
			}
			if err := window(false); err != nil {
				return err
			}
			stored, _, err := fixture.queue.GetMessagesFromDLQ(ctx, noAck, 2, 10, nil)
			if err != nil || len(stored) != 3 {
				return fmt.Errorf("%s physical rows=%d: %v", label, len(stored), err)
			}
			if err := fixture.auditRefill(ctx, page.ReplicationTasks, stored); err != nil {
				return fmt.Errorf("%s inventory: %w", label, err)
			}
			for i, task := range stale.ReplicationTasks {
				if !proto.Equal(task, stored[i+1]) {
					return fmt.Errorf("%s stale cursor returned unexpected task at %d", label, i)
				}
			}
			fmt.Printf("Admin %s stale=1,2 inventory=0,1,2\n", label)
			for offset, task := range stored {
				if task.SourceTaskId != int64(offset) || task.GetNamespaceTaskAttributes().GetInfo().GetDescription() != marker {
					return fmt.Errorf("%s unexpected refill task %v", label, task)
				}
				if int64(offset) > ack && !proto.Equal(task, page.ReplicationTasks[int64(offset)-ack-1]) {
					return fmt.Errorf("%s different payload at %d", label, offset)
				}
			}
			rows, storedAck, err := fixture.stored(ctx)
			if err != nil || rows != "0,1,2" || storedAck != ack {
				return fmt.Errorf("%s after read rows=%q ack=%d: %v", label, rows, storedAck, err)
			}
			want := "1|1|3|2|0|1"
			if ack == noAck {
				want = "0|-1|3|0||"
			}
			result, err := fixture.sql(ctx, string(diagnostic))
			if err != nil || result != want {
				return fmt.Errorf("%s diagnostic %q want %q: %v", label, result, want, err)
			}
			current, err := fixture.sql(ctx, snapshot)
			if err != nil || current != original {
				return fmt.Errorf("%s changed refill or metadata: %v", label, err)
			}
			fmt.Printf("Admin %s owner=%s stored=%s ack=%d visible=%d diagnostic=%s unchanged=true\n", label, owner, rows, ack, len(page.ReplicationTasks), result)
		}
		if err := fixture.queue.RangeDeleteMessagesFromDLQ(ctx, noAck, 2); err != nil {
			return err
		}
		if err := fixture.restoreAcks(ctx, deadQueue, fixture.saved); err != nil {
			return err
		}
	}
	return nil
}

func adminDLQJob(ctx context.Context, local *restoreCluster, manager persistence.HistoryTaskQueueManager, ns, operation string) error {
	client := admin.NewAdminServiceClient(local.conn)
	target := "admin-dlq-" + operation + "-" + uuid.NewString()
	queue := persistence.QueueKey{QueueType: persistence.QueueTypeHistoryDLQ, Category: tasks.CategoryTimer, SourceCluster: local.name, TargetCluster: target}
	if _, err := manager.CreateQueue(ctx, &persistence.CreateQueueRequest{QueueKey: queue}); err != nil {
		return err
	}
	count, limit, batch := 5, int64(3), int32(2)
	kind, state := server.DLQ_OPERATION_TYPE_MERGE, server.DLQ_OPERATION_STATE_COMPLETED
	switch operation {
	case "purge":
		kind, limit = server.DLQ_OPERATION_TYPE_PURGE, 2
	case "cancel":
		count, limit, batch, state = 300, 299, 1, server.DLQ_OPERATION_STATE_FAILED
	}
	for index := range count {
		workflow := fmt.Sprintf("%s-%d", target, index)
		_, err := manager.EnqueueTask(ctx, &persistence.EnqueueTaskRequest{
			QueueType: queue.QueueType, SourceCluster: local.name, TargetCluster: target,
			SourceShardID: int(common.WorkflowIDToHistoryShard(ns, workflow, 4)),
			Task: &tasks.UserTimerTask{
				WorkflowKey:         definition.NewWorkflowKey(ns, workflow, uuid.NewString()),
				VisibilityTimestamp: time.Now().UTC().Add(24 * time.Hour), TaskID: int64(100 + index), EventID: int64(index),
			},
		})
		if err != nil {
			return err
		}
	}
	key := &commonspb.HistoryDLQKey{TaskCategory: int32(tasks.CategoryIDTimer), SourceCluster: local.name, TargetCluster: target}
	last := &commonspb.HistoryDLQTaskMetadata{MessageId: limit}
	var token []byte
	if operation == "purge" {
		resp, err := client.PurgeDLQTasks(ctx, &admin.PurgeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last})
		if err != nil {
			return err
		}
		token = resp.JobToken
	} else {
		resp, err := client.MergeDLQTasks(ctx, &admin.MergeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last, BatchSize: batch})
		if err != nil {
			return err
		}
		token = resp.JobToken
	}
	var job admin.DLQJobToken
	if proto.Unmarshal(token, &job) != nil || job.WorkflowId == "" || job.RunId == "" {
		return fmt.Errorf("invalid DLQ job token")
	}
	describe := &admin.DescribeDLQJobRequest{JobToken: token}
	stop := &admin.CancelDLQJobRequest{JobToken: token, Reason: "Admin DLQ control"}
	if operation == "cancel" {
		if err := awaitRestore(ctx, "DLQ merge made progress", func(ctx context.Context) error {
			page, err := manager.ReadRawTasks(ctx, &persistence.ReadRawTasksRequest{QueueKey: queue, PageSize: 1})
			if err != nil || len(page.Tasks) != 1 || page.Tasks[0].MessageMetadata.ID < 2 {
				return fmt.Errorf("waiting for two batches: %v", err)
			}
			return nil
		}); err != nil {
			return err
		}
		running, err := client.DescribeDLQJob(ctx, describe)
		if err != nil || running.OperationState != server.DLQ_OPERATION_STATE_RUNNING || running.EndTime != nil || running.MessagesProcessed == 0 {
			return fmt.Errorf("expected running merge: %v, %v", running, err)
		}
		canceled, err := client.CancelDLQJob(ctx, stop)
		if err != nil || !canceled.GetCanceled() {
			return fmt.Errorf("cancel running job: %v, %v", canceled, err)
		}
	}
	if err := awaitRestore(ctx, "DLQ workflow closed", func(ctx context.Context) error {
		resp, err := local.workflow.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{
			Namespace: primitives.SystemLocalNamespace, Execution: &commonpb.WorkflowExecution{WorkflowId: job.WorkflowId, RunId: job.RunId},
		})
		if err != nil || resp.GetWorkflowExecutionInfo().GetStatus() == enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("waiting for %s: %v", job.RunId, err)
		}
		return nil
	}); err != nil {
		return err
	}
	result, err := client.DescribeDLQJob(ctx, describe)
	if err != nil || !proto.Equal(result.DlqKey, key) || result.OperationType != kind || result.OperationState != state || result.MaxMessageId != limit ||
		result.StartTime == nil || result.EndTime == nil || result.EndTime.AsTime().Before(result.StartTime.AsTime()) {
		return fmt.Errorf("terminal job: %v, %v", result, err)
	}
	late, err := client.CancelDLQJob(ctx, stop)
	if err != nil || late.GetCanceled() {
		return fmt.Errorf("cancel closed job: %v, %v", late, err)
	}
	page, err := client.GetDLQTasks(ctx, &admin.GetDLQTasksRequest{DlqKey: key, PageSize: 1000})
	if err != nil || len(page.GetDlqTasks()) == 0 || len(page.NextPageToken) == 0 {
		return fmt.Errorf("expected remaining tasks: %d, %v", len(page.GetDlqTasks()), err)
	}
	tail, err := client.GetDLQTasks(ctx, &admin.GetDLQTasksRequest{DlqKey: key, PageSize: 1000, NextPageToken: page.NextPageToken})
	if err != nil || len(tail.GetDlqTasks()) != 0 || len(tail.NextPageToken) != 0 {
		return fmt.Errorf("expected empty final page: %v, %v", tail, err)
	}
	removed := int64(count - len(page.DlqTasks))
	if operation == "cancel" {
		if result.MessagesProcessed < 1 || removed < result.MessagesProcessed || removed > result.MessagesProcessed+1 {
			return fmt.Errorf("canceled job removed %d: %v", removed, result)
		}
	} else if removed != limit+1 || result.MessagesProcessed != removed || result.LastProcessedMessageId != limit {
		return fmt.Errorf("removed %d: %v", removed, result)
	}
	for index, task := range page.DlqTasks {
		if task.Metadata == nil || task.Metadata.MessageId != removed+int64(index) || len(task.GetPayload().GetBlob().GetData()) == 0 {
			return fmt.Errorf("invalid remaining task %d: %v", index, task)
		}
	}
	if operation != "cancel" {
		want := "0"
		if operation == "merge" {
			want = "4"
		}
		db := &workerCluster{restoreCluster: local}
		timers, err := db.sql(ctx, "SELECT count(*) FROM timer_tasks WHERE position(convert_to('"+target+"-', 'UTF8') IN data) > 0")
		if err != nil || timers != want {
			return fmt.Errorf("found %s re-enqueued timers, want %s: %v", timers, want, err)
		}
	}
	fmt.Printf("Admin DLQ %s state=%v processed=%d remaining=%d lateCancel=false\n", operation, state, result.MessagesProcessed, len(page.DlqTasks))
	return nil
}
