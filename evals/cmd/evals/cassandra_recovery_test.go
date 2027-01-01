package main

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enumsspb "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	persistenceclient "go.temporal.io/server/common/persistence/client"
	driver "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
)

// Both stores lose the response to the same committed writes, and read the
// rows of an archetype other than workflows that the other one wrote.
func TestCassandraStoreRecovery(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RUST_RECOVERY") == "" {
		t.Skip("requires disposable Actions services")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	logger := log.NewNoopLogger()
	connect := func(port int) driver.Session {
		cfg := config.Cassandra{Hosts: "127.0.0.1", Port: port, Keyspace: "matching_test", MaxConns: 1, Timeout: 3 * time.Second}
		session, err := driver.NewSession(func() (*gocql.ClusterConfig, error) {
			return driver.NewCassandraCluster(cfg, resolver.NewNoopResolver())
		}, logger, metrics.NoopMetricsHandler)
		require.NoError(t, err)
		t.Cleanup(session.Close)
		return session
	}
	direct := connect(9042)
	proxy := startCQLProxy(t, "127.0.0.1:9042")
	lossy := connect(proxy.port)
	ser := serialization.NewSerializer()
	shards := cassandra.NewShardStore("alpha", direct, logger)
	for _, id := range []int32{61, 62, 63} {
		_, err := shards.GetOrCreateShard(ctx, &p.InternalGetOrCreateShardRequest{ShardID: id, CreateShardInfo: func() (int64, *commonpb.DataBlob, error) {
			blob, err := ser.ShardInfoToBlob(&pb.ShardInfo{ShardId: id, RangeId: 7})
			return 7, blob, err
		}})
		require.NoError(t, err)
	}
	rust := func(phase string, port int) {
		t.Helper()
		out, err := exec.CommandContext(ctx, os.Getenv("RUST_RECOVERY"), phase, strconv.Itoa(port)).CombinedOutput()
		t.Logf("Rust %s: %s", phase, out)
		require.NoError(t, err)
	}
	// Each caller sends the write once, hears nothing, and repeats it once on
	// purpose. A third request would be an automatic retry.
	sentTwice := func() {
		t.Helper()
		requests, withheld := proxy.seen()
		require.Equal(t, 2, requests)
		require.NotEmpty(t, withheld)
		require.EqualValues(t, cqlResult, withheld[0], "the lost response was an error")
	}

	// Asserting the ownership updates the range alone.
	updateShard := func(op byte, statements string, _ []byte) bool {
		return op == cqlExecute && strings.Contains(statements, "UPDATE executions SET shard = ?")
	}
	proxy.arm(updateShard)
	rust("shard", proxy.port)
	sentTwice()
	manager := p.NewShardPersistenceRetryableClient(
		p.NewShardManager(cassandra.NewShardStore("alpha", lossy, logger), ser),
		common.CreatePersistenceClientRetryPolicy(), persistenceclient.IsPersistenceTransientError)
	proxy.arm(updateShard)
	shard := &p.UpdateShardRequest{ShardInfo: &pb.ShardInfo{ShardId: 63, RangeId: 8}, PreviousRangeID: 7}
	err := manager.UpdateShard(ctx, shard)
	t.Logf("Go lost shard reply: %T %v", err, err)
	require.ErrorAs(t, err, new(*p.TimeoutError))
	require.ErrorAs(t, manager.UpdateShard(ctx, shard), new(*p.ShardOwnershipLostError))
	sentTwice()
	for _, id := range []int32{61, 63} {
		require.NoError(t, shards.AssertShardOwnership(ctx, &p.AssertShardOwnershipRequest{ShardID: id, RangeID: 8}))
	}

	const ns = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	const run = "66666666-6666-4666-8666-666666666666"
	const archetype = chasm.ArchetypeID(0x01020304)
	snapshot := func(id string, state enumsspb.WorkflowExecutionState, status enumspb.WorkflowExecutionStatus) p.InternalWorkflowSnapshot {
		info := &pb.WorkflowExecutionInfo{NamespaceId: ns, WorkflowId: id}
		infoBlob, err := ser.WorkflowExecutionInfoToBlob(info)
		require.NoError(t, err)
		exec := &pb.WorkflowExecutionState{RunId: run, State: state, Status: status}
		stateBlob, err := ser.WorkflowExecutionStateToBlob(exec)
		require.NoError(t, err)
		return p.InternalWorkflowSnapshot{NamespaceID: ns, WorkflowID: id, RunID: run, ExecutionInfo: info, ExecutionInfoBlob: infoBlob, ExecutionState: exec, ExecutionStateBlob: stateBlob, DBRecordVersion: 1, NextEventID: 1, LastWriteVersion: 5, Checksum: &commonpb.DataBlob{}}
	}
	store := cassandra.NewExecutionStore(direct, ser, logger)
	lossyStore := cassandra.NewExecutionStore(lossy, ser, logger)
	batch := func(op byte, _ string, _ []byte) bool { return op == cqlBatch }
	proxy.arm(batch)
	create := &p.InternalCreateWorkflowExecutionRequest{ShardID: 62, RangeID: 7, Mode: p.CreateWorkflowModeBrandNew, ArchetypeID: archetype, CheckRunAlreadyExists: true,
		NewWorkflowSnapshot: snapshot("go", enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)}
	_, err = lossyStore.CreateWorkflowExecution(ctx, create)
	t.Logf("Go lost create reply: %T %v", err, err)
	require.ErrorAs(t, err, new(*p.TimeoutError))
	_, err = lossyStore.CreateWorkflowExecution(ctx, create)
	require.ErrorAs(t, err, new(*p.WorkflowRunAlreadyExistsError))
	sentTwice()
	proxy.arm(batch)
	rust("create", proxy.port)
	sentTwice()

	appendNode := func(op byte, statements string, _ []byte) bool {
		return op == cqlExecute && strings.Contains(statements, "INSERT INTO history_node")
	}
	proxy.arm(appendNode)
	node := &p.InternalAppendHistoryNodesRequest{ShardID: 62, BranchInfo: &pb.HistoryBranch{TreeId: run, BranchId: run},
		Node: p.InternalHistoryNode{NodeID: 1, TransactionID: 1, Events: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{8, 1}}}}
	err = lossyStore.AppendHistoryNodes(ctx, node)
	t.Logf("Go lost history reply: %T %v", err, err)
	require.ErrorAs(t, err, new(*p.AppendHistoryTimeoutError))
	require.NoError(t, lossyStore.AppendHistoryNodes(ctx, node))
	sentTwice()
	proxy.arm(appendNode)
	rust("append", proxy.port)
	sentTwice()

	current := func(id string, archetype chasm.ArchetypeID) (*p.InternalGetCurrentExecutionResponse, error) {
		return store.GetCurrentExecution(ctx, &p.GetCurrentExecutionRequest{ShardID: 62, NamespaceID: ns, WorkflowID: id, ArchetypeID: archetype})
	}
	got, err := current("rust", archetype)
	require.NoError(t, err)
	require.Equal(t, run, got.RunID)
	_, err = current("rust", chasm.WorkflowArchetypeID)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	done := snapshot("rust", enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
	require.NoError(t, store.UpdateWorkflowExecution(ctx, &p.InternalUpdateWorkflowExecutionRequest{ShardID: 62, RangeID: 7, ArchetypeID: archetype, Mode: p.UpdateWorkflowModeUpdateCurrent,
		UpdateWorkflowMutation: p.InternalWorkflowMutation{NamespaceID: ns, WorkflowID: "rust", RunID: run, ExecutionInfo: done.ExecutionInfo, ExecutionInfoBlob: done.ExecutionInfoBlob, ExecutionState: done.ExecutionState, ExecutionStateBlob: done.ExecutionStateBlob, DBRecordVersion: 2, NextEventID: 1, LastWriteVersion: 5, Checksum: done.Checksum}}))

	rust("take-over", 9042)
	got, err = current("go", archetype)
	require.NoError(t, err)
	require.Equal(t, enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED, got.ExecutionState.State)
	rust("delete", 9042)
	_, err = current("go", archetype)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
}
