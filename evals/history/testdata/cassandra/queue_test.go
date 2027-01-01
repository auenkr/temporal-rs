package cassandra_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	driver "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/service/history/tasks"
)

func TestCassandraQueues(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	cfg := config.Cassandra{Hosts: "127.0.0.1", Port: 9042, Keyspace: "matching_test"}
	logger := log.NewNoopLogger()
	session, err := driver.NewSession(func() (*gocql.ClusterConfig, error) {
		return driver.NewCassandraCluster(cfg, resolver.NewNoopResolver())
	}, logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	defer session.Close()
	ser := serialization.NewSerializer()
	store := cassandra.NewExecutionStore(session, ser, logger)
	q := cassandra.NewQueueV2Store(session, logger)
	dir := t.TempDir()
	run := func(phase string) {
		out, err := exec.CommandContext(ctx, os.Getenv("RUST_QUEUES"), phase, dir).CombinedOutput()
		require.NoError(t, err, string(out))
		t.Logf("verified %s %s", phase, out)
	}
	for _, name := range []string{"one", "two", "three"} {
		_, err = q.CreateQueue(ctx, &p.InternalCreateQueueRequest{QueueType: 1, QueueName: name})
		require.NoError(t, err)
	}
	enqueue := func(name string, n byte) {
		out, err := q.EnqueueMessage(ctx, &p.InternalEnqueueMessageRequest{QueueType: 1, QueueName: name, Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{8, n}}})
		require.NoError(t, err)
		require.EqualValues(t, n, out.Metadata.ID)
	}
	for i := byte(0); i < 3; i++ {
		enqueue("one", i)
	}
	first, err := q.ReadMessages(ctx, &p.InternalReadMessagesRequest{QueueType: 1, QueueName: "one", PageSize: 1})
	require.NoError(t, err)
	require.Equal(t, []byte{0}, first.NextPageToken)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "messages"), first.NextPageToken, 0600))
	list, err := q.ListQueues(ctx, &p.InternalListQueuesRequest{QueueType: 1, PageSize: 1})
	require.NoError(t, err)
	require.Len(t, list.Queues, 1)
	require.NotEmpty(t, list.NextPageToken)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "list"), list.NextPageToken, 0600))
	for _, id := range []int64{10, 11, 12} {
		require.NoError(t, store.PutReplicationTaskToDLQ(ctx, &p.PutReplicationTaskToDLQRequest{ShardID: 55, SourceClusterName: "east", TaskInfo: &pb.ReplicationTaskInfo{TaskId: id, WorkflowId: "go"}}))
	}
	read := &p.GetReplicationTasksFromDLQRequest{SourceClusterName: "east", GetHistoryTasksRequest: p.GetHistoryTasksRequest{ShardID: 55, InclusiveMinTaskKey: tasks.NewImmediateKey(10), ExclusiveMaxTaskKey: tasks.NewImmediateKey(99), BatchSize: 1}}
	dlq, err := store.GetReplicationTasksFromDLQ(ctx, read)
	require.NoError(t, err)
	require.Len(t, dlq.Tasks, 1)
	require.NotEmpty(t, dlq.NextPageToken)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "dlq"), dlq.NextPageToken, 0600))
	run("handoff")
	token := func(file string) []byte {
		data, err := os.ReadFile(filepath.Join(dir, file))
		require.NoError(t, err)
		return data
	}
	rest, err := q.ReadMessages(ctx, &p.InternalReadMessagesRequest{QueueType: 1, QueueName: "one", PageSize: 10, NextPageToken: token("messages")})
	require.NoError(t, err)
	require.Len(t, rest.Messages, 2)
	require.EqualValues(t, 2, rest.Messages[0].MetaData.ID)
	require.Equal(t, []byte{8, 3}, rest.Messages[1].Data.Data)
	last, err := q.ListQueues(ctx, &p.InternalListQueuesRequest{QueueType: 1, PageSize: 5, NextPageToken: token("list")})
	require.NoError(t, err)
	require.Len(t, last.Queues, 1)
	require.ElementsMatch(t, []string{"one", "two", "three"}, []string{list.Queues[0].QueueName, string(token("middle")), last.Queues[0].QueueName})
	read.NextPageToken = token("dlq")
	read.BatchSize = 10
	dlq, err = store.GetReplicationTasksFromDLQ(ctx, read)
	require.NoError(t, err)
	require.Len(t, dlq.Tasks, 2)
	for i, task := range dlq.Tasks {
		decoded, err := ser.ReplicationTaskInfoFromBlob(task.Blob)
		require.NoError(t, err)
		require.EqualValues(t, 12+i, decoded.TaskId)
		require.Equal(t, []string{"go", "rust"}[i], decoded.WorkflowId)
	}
	require.NoError(t, store.RangeDeleteReplicationTaskFromDLQ(ctx, &p.RangeDeleteReplicationTaskFromDLQRequest{SourceClusterName: "east", RangeCompleteHistoryTasksRequest: p.RangeCompleteHistoryTasksRequest{ShardID: 55, InclusiveMinTaskKey: tasks.NewImmediateKey(12), ExclusiveMaxTaskKey: tasks.NewImmediateKey(13)}}))
	read.NextPageToken = nil
	dlq, err = store.GetReplicationTasksFromDLQ(ctx, read)
	require.NoError(t, err)
	require.Len(t, dlq.Tasks, 1)
	require.EqualValues(t, 13, dlq.Tasks[0].Key.TaskID)
	require.NoError(t, store.DeleteReplicationTaskFromDLQ(ctx, &p.DeleteReplicationTaskFromDLQRequest{SourceClusterName: "east", CompleteHistoryTaskRequest: p.CompleteHistoryTaskRequest{ShardID: 55, TaskKey: tasks.NewImmediateKey(13)}}))
	empty, err := store.IsReplicationDLQEmpty(ctx, read)
	require.NoError(t, err)
	require.True(t, empty)
	deleted, err := q.RangeDeleteMessages(ctx, &p.InternalRangeDeleteMessagesRequest{QueueType: 1, QueueName: "one", InclusiveMaxMessageMetadata: p.MessageMetadata{ID: 99}})
	require.NoError(t, err)
	require.EqualValues(t, 2, deleted.MessagesDeleted)
	enqueue("one", 4)
	run("retry")
	final, err := q.ReadMessages(ctx, &p.InternalReadMessagesRequest{QueueType: 1, QueueName: "one", PageSize: 10})
	require.NoError(t, err)
	require.Len(t, final.Messages, 1)
	require.EqualValues(t, 5, final.Messages[0].MetaData.ID)
	_, err = q.CreateQueue(ctx, &p.InternalCreateQueueRequest{QueueType: 2, QueueName: "one"})
	require.ErrorIs(t, err, p.ErrQueueAlreadyExists)

	_, err = q.CreateQueue(ctx, &p.InternalCreateQueueRequest{QueueType: 3, QueueName: "race"})
	require.NoError(t, err)
	run("contend")
	order := token("order")
	require.ElementsMatch(t, []byte{0, 1, 2, 3, 4, 5, 6, 7}, order)
	verify := func(first int, values []byte) {
		rows, err := q.ReadMessages(ctx, &p.InternalReadMessagesRequest{QueueType: 3, QueueName: "race", PageSize: 20})
		require.NoError(t, err)
		require.Len(t, rows.Messages, len(values))
		for i, value := range values {
			require.EqualValues(t, first+i, rows.Messages[i].MetaData.ID)
			require.Equal(t, []byte{8, value}, rows.Messages[i].Data.Data)
		}
	}
	verify(0, order)
	// Reproduce the durable cut between the physical delete and metadata CAS.
	cluster := gocql.NewCluster("127.0.0.1")
	cluster.Keyspace = "matching_test"
	raw, err := cluster.CreateSession()
	require.NoError(t, err)
	defer raw.Close()
	if os.Getenv("HISTORY_RF3") == "true" {
		ring := func(action string) {
			cmd := exec.CommandContext(ctx, "bash", filepath.Join(os.Getenv("GITHUB_WORKSPACE"), "evals/matching/testdata/cassandra/ring.sh"), action)
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			require.NoError(t, cmd.Run())
		}
		wait := func(file string, timeout time.Duration) {
			require.Eventually(t, func() bool {
				_, err := os.Stat(filepath.Join(dir, file))
				return err == nil
			}, timeout, 50*time.Millisecond, file)
		}
		release := func(file string) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, file), nil, 0600))
		}
		cmd := exec.CommandContext(ctx, os.Getenv("RUST_QUEUES"), "interrupt", dir)
		cmd.Env = append(os.Environ(), "QUEUE_CAS_GATE="+dir)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		require.NoError(t, cmd.Start())
		defer func() {
			if cmd.ProcessState == nil {
				cancel()
				_ = cmd.Wait()
			}
		}()
		wait("deleted", 20*time.Second)
		verify(5, order[5:])
		var version int64
		readVersion := func() error {
			return raw.Query("SELECT version FROM queues WHERE queue_type=3 AND queue_name='race'").Consistency(gocql.LocalQuorum).WithContext(ctx).Scan(&version)
		}
		require.NoError(t, readVersion())
		require.Zero(t, version)
		ring("outage")
		release("resume")
		req := &p.InternalEnqueueMessageRequest{QueueType: 3, QueueName: "race", Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{8, 9}}}
		started := time.Now()
		_, err = q.EnqueueMessage(ctx, req)
		t.Logf("Go enqueue failed in %v with %T %v", time.Since(started), err, err)
		require.ErrorAs(t, err, new(*serviceerror.Unavailable))
		require.Less(t, time.Since(started), 15*time.Second)
		wait("failed", 20*time.Second)
		ring("restore")
		require.Eventually(t, func() bool { return readVersion() == nil }, 45*time.Second, time.Second)
		require.Zero(t, version)
		verify(5, order[5:])
		release("restored")
		require.NoError(t, cmd.Wait())
		require.NoError(t, readVersion())
		require.EqualValues(t, 1, version)
		next, err := q.EnqueueMessage(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 9, next.Metadata.ID)
		verify(5, append(order[5:], 8, 9))
		return
	}
	require.NoError(t, raw.Query("DELETE FROM queue_messages WHERE queue_type=3 AND queue_name='race' AND queue_partition=0 AND message_id>=0 AND message_id<=4").WithContext(ctx).Exec())
	verify(5, order[5:])
	deleted, err = q.RangeDeleteMessages(ctx, &p.InternalRangeDeleteMessagesRequest{QueueType: 3, QueueName: "race", InclusiveMaxMessageMetadata: p.MessageMetadata{ID: 1}})
	require.NoError(t, err)
	require.EqualValues(t, 2, deleted.MessagesDeleted)
	run("recover")
	verify(5, append(order[5:], 8))
	enqueueRace, err := q.EnqueueMessage(ctx, &p.InternalEnqueueMessageRequest{QueueType: 3, QueueName: "race", Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{8, 9}}})
	require.NoError(t, err)
	require.EqualValues(t, 9, enqueueRace.Metadata.ID)
	verify(5, append(order[5:], 8, 9))
}
