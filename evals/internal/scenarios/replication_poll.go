package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strings"

	common "go.temporal.io/api/common/v1"
	events "go.temporal.io/api/history/v1"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	replication "go.temporal.io/server/api/replication/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func replicationPoll(ctx context.Context, service history.HistoryServiceClient, shard int32, ns string, execution *common.WorkflowExecution, stored *events.History) error {
	token := &replication.ReplicationToken{ShardId: shard, LastProcessedMessageId: -1, LastRetrievedMessageId: 9}
	poll := func(cluster string, tokens ...*replication.ReplicationToken) (*history.GetReplicationMessagesResponse, error) {
		return service.GetReplicationMessages(ctx, &history.GetReplicationMessagesRequest{ClusterName: cluster, Tokens: tokens})
	}
	if os.Getenv("LEGACY_DLQ_CONFIG") == "" {
		for _, tokens := range [][]*replication.ReplicationToken{nil, {token}} {
			_, err := poll("active", tokens...)
			if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "The cluster has global namespace disabled. The operation is not supported." {
				return fmt.Errorf("replication disabled: %v", err)
			}
		}
		return nil
	}
	if empty, err := poll("active"); err != nil || len(empty.GetShardMessages()) != 0 {
		return fmt.Errorf("empty replication poll: %v", err)
	}
	if missing, err := poll("missing", token); err != nil || len(missing.GetShardMessages()) != 0 {
		return fmt.Errorf("unknown cluster should omit shard: %v", err)
	}
	query := func(sql string) (string, error) {
		cmd := exec.CommandContext(ctx, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", fmt.Sprintf("shard=%d", shard))
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(sql)
		out, err := cmd.Output()
		return strings.TrimSpace(string(out)), err
	}
	stamp := &timestamppb.Timestamp{Seconds: 1700000000}
	const inventory = `SELECT string_agg(task_id::text,',' ORDER BY task_id) FROM replication_tasks WHERE shard_id=:shard AND task_id BETWEEN 10 AND 11;`
	for _, id := range []int64{10, 11} {
		data, err := proto.Marshal(&persistence.ReplicationTaskInfo{
			NamespaceId: ns, WorkflowId: execution.WorkflowId, RunId: execution.RunId, TaskId: id, VisibilityTime: stamp,
			TaskType: enums.TASK_TYPE_REPLICATION_HISTORY, FirstEventId: 1, NextEventId: 3, Version: stored.Events[0].Version,
		})
		if err != nil {
			return err
		}
		if _, err := query(fmt.Sprintf(`INSERT INTO replication_tasks VALUES (:shard,%d,decode('%x','hex'),'Proto3');`, id, data)); err != nil {
			return fmt.Errorf("seed replication task: %w", err)
		}
	}
	bad := &replication.ReplicationToken{ShardId: 0, LastProcessedMessageId: -1}
	for _, id := range []int64{10, 10, 11} {
		token.LastRetrievedMessageId = id - 1
		if id == 11 {
			token.LastProcessedMessageId, token.LastProcessedVisibilityTime = 10, stamp
		}
		resp, err := poll("active", bad, token)
		page := resp.GetShardMessages()[shard]
		if err != nil || len(resp.GetShardMessages()) != 1 || len(page.GetReplicationTasks()) != 1 || page.LastRetrievedMessageId != id || !page.HasMore || !proto.Equal(page.GetSyncShardStatus().GetStatusTime(), stamp) {
			return fmt.Errorf("replication page %d: shards=%d tasks=%d cursor=%d more=%v time=%v: %v", id, len(resp.GetShardMessages()), len(page.GetReplicationTasks()), page.GetLastRetrievedMessageId(), page.GetHasMore(), page.GetSyncShardStatus().GetStatusTime(), err)
		}
		task := page.ReplicationTasks[0]
		attrs := task.GetHistoryTaskAttributes()
		var batch events.History
		if task.TaskType != enums.REPLICATION_TASK_TYPE_HISTORY_V2_TASK || task.SourceTaskId != id || !proto.Equal(task.VisibilityTime, stamp) || attrs.GetNamespaceId() != ns || attrs.WorkflowId != execution.WorkflowId || attrs.RunId != execution.RunId || proto.Unmarshal(attrs.GetEvents().GetData(), &batch) != nil || !proto.Equal(&batch, &events.History{Events: stored.Events[:2]}) {
			return fmt.Errorf("replication task %d differs from stored history", id)
		}
		fmt.Printf("replication poll task=%d cursor=%d ack=%d exact first batch\n", id, page.LastRetrievedMessageId, token.LastProcessedMessageId)
	}
	token.LastRetrievedMessageId, token.LastProcessedMessageId = 11, -1
	empty, err := poll("active", token)
	page := empty.GetShardMessages()[shard]
	if err != nil || page == nil || len(page.ReplicationTasks) != 0 || page.HasMore || page.LastRetrievedMessageId <= 11 || page.GetSyncShardStatus().GetStatusTime() == nil {
		return fmt.Errorf("replication empty tail: cursor=%d: %v", page.GetLastRetrievedMessageId(), err)
	}
	token.LastRetrievedMessageId = math.MaxInt64
	if ahead, err := poll("active", token); err != nil || len(ahead.GetShardMessages()) != 0 {
		return fmt.Errorf("ahead cursor should omit shard: %v", err)
	}
	state, err := service.GetReplicationStatus(ctx, &history.GetReplicationStatusRequest{RemoteClusters: []string{"active"}})
	if err != nil {
		return err
	}
	var ack *history.ShardReplicationStatusPerCluster
	for _, item := range state.Shards {
		if item.ShardId == shard {
			ack = item.RemoteClusters["active"]
		}
	}
	if ack.GetAckedTaskId() != 10 || !proto.Equal(ack.GetAckedTaskVisibilityTime(), stamp) {
		return fmt.Errorf("remote acknowledgement mismatch: %v", ack)
	}
	if ids, err := query(inventory); err != nil || ids != "10,11" {
		return fmt.Errorf("poll changed replication rows: %q %v", ids, err)
	}
	raw, err := query(`SELECT encode(data,'hex') FROM shards WHERE shard_id=:shard;`)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(raw)
	var info persistence.ShardInfo
	if err != nil || proto.Unmarshal(data, &info) != nil {
		return fmt.Errorf("invalid persisted shard")
	}
	reader := int64(1)<<32 | int64(shard)
	scopes := info.QueueStates[3].GetReaderStates()[reader].GetScopes()
	if len(scopes) != 1 || scopes[0].GetRange().GetInclusiveMin().GetTaskId() != 11 || scopes[0].GetRange().GetExclusiveMax().GetTaskId() != math.MaxInt64 || scopes[0].GetPredicate().GetPredicateType() != enums.PREDICATE_TYPE_UNIVERSAL {
		return fmt.Errorf("replication reader %d missing persisted [11, MaxInt64) scope: %v", reader, scopes)
	}
	fmt.Printf("replication poll persisted reader=%d next=11, queue retained 10,11\n", reader)
	return nil
}
