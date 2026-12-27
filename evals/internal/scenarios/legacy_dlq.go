package scenarios

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"

	common "go.temporal.io/api/common/v1"
	events "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func legacyDLQ(ctx context.Context, service history.HistoryServiceClient, shard int32, namespace, ns string, execution *common.WorkflowExecution) error {
	db := os.Getenv("DBNAME")
	global := os.Getenv("LEGACY_DLQ_CONFIG") != ""
	allowed := db == "temporal_baseline" || db == "temporal_rust_history"
	if global {
		allowed = db == "temporal_dlq_go" || db == "temporal_dlq_rust"
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || !allowed {
		return fmt.Errorf("legacy DLQ requires disposable Actions databases")
	}
	query := func(sql, want string) error {
		cmd := exec.CommandContext(ctx, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", os.Getenv("SQL_USER"), "-d", db, "-v", fmt.Sprintf("shard=%d", shard))
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(sql + `SELECT source_cluster_name,task_id FROM replication_tasks_dlq WHERE shard_id=:shard ORDER BY 1,2;`)
		out, err := cmd.CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != want {
			return fmt.Errorf("legacy DLQ rows %q want %q: %v", out, want, err)
		}
		fmt.Printf("legacy DLQ rows %q\n", want)
		return nil
	}
	const disabled = "The cluster has global namespace disabled. The operation is not supported."
	empty, err := service.GetDLQReplicationMessages(ctx, &history.GetDLQReplicationMessagesRequest{})
	if global && (err != nil || len(empty.GetReplicationTasks()) != 0) {
		return fmt.Errorf("enabled replication: %v %v", empty, err)
	}
	if !global && (status.Code(err) != codes.Unavailable || status.Convert(err).Message() != disabled) {
		return fmt.Errorf("legacy DLQ replication gate: %v", err)
	}
	get := &history.GetDLQMessagesRequest{Type: enums.DEAD_LETTER_QUEUE_TYPE_REPLICATION, MaximumPageSize: 1, InclusiveEndMessageId: 9}
	merge := &history.MergeDLQMessagesRequest{Type: get.Type, MaximumPageSize: 1, InclusiveEndMessageId: 9}
	purge := &history.PurgeDLQMessagesRequest{Type: get.Type, InclusiveEndMessageId: 9}
	for _, test := range []struct {
		id      int32
		message string
	}{{0, "shard Id cannot be equal or lower than zero"}, {shard, "unknown cluster"}} {
		get.ShardId, merge.ShardId, purge.ShardId = test.id, test.id, test.id
		_, readErr := service.GetDLQMessages(ctx, get)
		_, mergeErr := service.MergeDLQMessages(ctx, merge)
		_, purgeErr := service.PurgeDLQMessages(ctx, purge)
		for _, failure := range []error{readErr, mergeErr, purgeErr} {
			if status.Code(failure) != codes.InvalidArgument || status.Convert(failure).Message() != test.message {
				return fmt.Errorf("legacy DLQ expected %q: %v", test.message, failure)
			}
		}
	}
	get.SourceCluster, merge.SourceCluster, purge.SourceCluster = "active", "active", "active"
	page, err := service.GetDLQMessages(ctx, get)
	if err != nil || !proto.Equal(page, &history.GetDLQMessagesResponse{Type: get.Type}) {
		return fmt.Errorf("legacy DLQ empty read %v: %v", page, err)
	}
	merged, err := service.MergeDLQMessages(ctx, merge)
	if err != nil || !proto.Equal(merged, &history.MergeDLQMessagesResponse{}) {
		return fmt.Errorf("legacy DLQ empty merge %v: %v", merged, err)
	}
	resp, err := service.GetWorkflowExecutionHistory(ctx, &history.GetWorkflowExecutionHistoryRequest{NamespaceId: ns, Request: &wf.GetWorkflowExecutionHistoryRequest{Namespace: namespace, Execution: execution, MaximumPageSize: 10}})
	if err != nil {
		return err
	}
	stored := resp.GetHistory()
	if stored == nil {
		stored = resp.GetResponse().GetHistory()
	}
	if len(stored.GetEvents()) < 2 {
		return fmt.Errorf("legacy DLQ missing first batch: %v", stored)
	}
	version := stored.Events[0].Version
	if err := replicationPoll(ctx, service, shard, ns, execution, stored); err != nil {
		return err
	}
	data, err := proto.Marshal(&persistence.ReplicationTaskInfo{NamespaceId: ns, WorkflowId: execution.WorkflowId, RunId: execution.RunId, TaskType: enums.TASK_TYPE_REPLICATION_HISTORY, FirstEventId: 1, NextEventId: 3, Version: version})
	if err != nil {
		return err
	}
	const rows = "active|9\nactive|10\nactive|11\nother|10"
	if err := query(`INSERT INTO replication_tasks_dlq SELECT source,:shard,id,decode('`+hex.EncodeToString(data)+`','hex'),'Proto3' FROM (VALUES ('active',9),('active',10),('active',11),('other',10)) seeded(source,id);`, rows); err != nil {
		return err
	}
	get.InclusiveEndMessageId, merge.InclusiveEndMessageId, purge.InclusiveEndMessageId = 10, 10, 10
	get.NextPageToken = binary.LittleEndian.AppendUint64(nil, 11)
	page, err = service.GetDLQMessages(ctx, get)
	if err != nil || !proto.Equal(page, &history.GetDLQMessagesResponse{Type: get.Type}) {
		return fmt.Errorf("legacy DLQ cursor %v: %v", page, err)
	}
	get.NextPageToken = nil
	if global {
		if err := legacySync(ctx, service, ns, execution); err != nil {
			return err
		}
		get.InclusiveEndMessageId = 11
		for _, id := range []int64{10, 11} {
			info := &replication.ReplicationTaskInfo{NamespaceId: ns, WorkflowId: execution.WorkflowId, RunId: execution.RunId, TaskType: enums.TASK_TYPE_REPLICATION_HISTORY, FirstEventId: 1, NextEventId: 3, Version: version, TaskId: id}
			direct, err := service.GetDLQReplicationMessages(ctx, &history.GetDLQReplicationMessagesRequest{TaskInfos: []*replication.ReplicationTaskInfo{info}})
			if err != nil || len(direct.GetReplicationTasks()) != 1 {
				return fmt.Errorf("legacy DLQ direct task %d: %v %v", id, direct, err)
			}
			task := direct.ReplicationTasks[0]
			attrs := task.GetHistoryTaskAttributes()
			var batch events.History
			if task.SourceTaskId != id || attrs.GetNamespaceId() != ns || attrs.WorkflowId != execution.WorkflowId || attrs.RunId != execution.RunId || proto.Unmarshal(attrs.GetEvents().GetData(), &batch) != nil || !proto.Equal(&batch, &events.History{Events: stored.Events[:2]}) {
				return fmt.Errorf("legacy DLQ history mismatch %v", task)
			}
			page, err = service.GetDLQMessages(ctx, get)
			want := &history.GetDLQMessagesResponse{Type: get.Type, ReplicationTasksInfo: []*replication.ReplicationTaskInfo{info}, ReplicationTasks: direct.ReplicationTasks}
			if id == 10 {
				want.NextPageToken = binary.LittleEndian.AppendUint64(nil, 11)
			}
			if err != nil || !proto.Equal(page, want) {
				return fmt.Errorf("legacy DLQ page %d: %v %v", id, page, err)
			}
			get.NextPageToken = page.NextPageToken
			fmt.Printf("legacy DLQ task=%d version=%d exact first batch cursor=%x\n", id, version, get.NextPageToken)
		}
		merged, err := service.MergeDLQMessages(ctx, merge)
		if err != nil || len(merged.GetNextPageToken()) != 0 {
			return fmt.Errorf("legacy DLQ replay: %v %v", merged, err)
		}
		if err := query("", "active|9\nactive|11\nother|10"); err != nil {
			return err
		}
		purge.InclusiveEndMessageId = 11
		if _, err := service.PurgeDLQMessages(ctx, purge); err != nil {
			return err
		}
		return query("", "active|9\nother|10")
	}
	_, readErr := service.GetDLQMessages(ctx, get)
	_, mergeErr := service.MergeDLQMessages(ctx, merge)
	fmt.Printf("legacy DLQ populated read=%v merge=%v\n", readErr, mergeErr)
	for _, failure := range []error{readErr, mergeErr} {
		if status.Code(failure) != codes.Unavailable || status.Convert(failure).Message() != disabled {
			return fmt.Errorf("unexpected populated result with replication disabled: %v", failure)
		}
	}
	if err := query("", rows); err != nil {
		return err
	}
	if _, err := service.PurgeDLQMessages(ctx, purge); err != nil {
		return err
	}
	return query("", "active|9\nactive|11\nother|10")
}
