package cassandra_test

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	enums "go.temporal.io/server/api/enums/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	driver "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/protobuf/proto"
)

func TestExecutionHandoff(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cfg := config.Cassandra{Hosts: "127.0.0.1", Port: 9042, Keyspace: "matching_test"}
	logger := log.NewNoopLogger()
	session, err := driver.NewSession(func() (*gocql.ClusterConfig, error) {
		return driver.NewCassandraCluster(cfg, resolver.NewNoopResolver())
	}, logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	defer session.Close()
	ser := serialization.NewSerializer()
	shard := cassandra.NewShardStore("alpha", session, logger)
	_, err = shard.GetOrCreateShard(ctx, &p.InternalGetOrCreateShardRequest{ShardID: 51, CreateShardInfo: func() (int64, *commonpb.DataBlob, error) {
		b, err := ser.ShardInfoToBlob(&pb.ShardInfo{ShardId: 51, RangeId: 7})
		return 7, b, err
	}})
	require.NoError(t, err)
	store := cassandra.NewExecutionStore(session, ser, logger)
	const ns = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	const a = "11111111-1111-4111-8111-111111111111"
	const b = "22222222-2222-4222-8222-222222222222"
	const wf = "handoff"
	payload := func(n byte) *commonpb.DataBlob {
		return &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{8, n}}
	}
	info := &pb.WorkflowExecutionInfo{NamespaceId: ns, WorkflowId: wf}
	ib, err := ser.WorkflowExecutionInfoToBlob(info)
	require.NoError(t, err)
	state := &pb.WorkflowExecutionState{RunId: a, State: enums.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}
	sb, err := ser.WorkflowExecutionStateToBlob(state)
	require.NoError(t, err)
	event := func(run string, n int64) *p.InternalAppendHistoryNodesRequest {
		return &p.InternalAppendHistoryNodesRequest{ShardID: 51, BranchInfo: &pb.HistoryBranch{TreeId: run, BranchId: run}, TreeInfo: payload(1), IsNewBranch: n == 1, Node: p.InternalHistoryNode{NodeID: n, TransactionID: n, PrevTransactionID: n - 1, Events: payload(byte(n))}}
	}
	work := func(id int64) map[tasks.Category][]p.InternalHistoryTask {
		return map[tasks.Category][]p.InternalHistoryTask{tasks.CategoryTransfer: {{Key: tasks.NewImmediateKey(id), Blob: payload(byte(id))}}}
	}
	create := &p.InternalCreateWorkflowExecutionRequest{ShardID: 51, RangeID: 7, Mode: p.CreateWorkflowModeBrandNew, ArchetypeID: chasm.WorkflowArchetypeID, CheckRunAlreadyExists: true,
		NewWorkflowSnapshot: p.InternalWorkflowSnapshot{NamespaceID: ns, WorkflowID: wf, RunID: a, ExecutionInfo: info, ExecutionInfoBlob: ib, ExecutionState: state, ExecutionStateBlob: sb, DBRecordVersion: 1, NextEventID: 2, LastWriteVersion: 5, Tasks: work(1), TimerInfos: map[string]*commonpb.DataBlob{"go": payload(1)}, Checksum: payload(1)}, NewWorkflowNewEvents: []*p.InternalAppendHistoryNodesRequest{event(a, 1)}}
	_, err = store.CreateWorkflowExecution(ctx, create)
	require.NoError(t, err)
	_, err = store.CreateWorkflowExecution(ctx, create)
	require.ErrorAs(t, err, new(*p.WorkflowRunAlreadyExistsError))
	run := func(phase string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, os.Getenv("RUST_EXECUTION"), phase).CombinedOutput()
		require.NoError(t, err, string(out))
		t.Logf("verified Rust %s", phase)
	}
	get := func(id string) (*p.InternalGetWorkflowExecutionResponse, error) {
		return store.GetWorkflowExecution(ctx, &p.GetWorkflowExecutionRequest{ShardID: 51, NamespaceID: ns, WorkflowID: wf, RunID: id, ArchetypeID: chasm.WorkflowArchetypeID})
	}
	cur := &p.GetCurrentExecutionRequest{ShardID: 51, NamespaceID: ns, WorkflowID: wf, ArchetypeID: chasm.WorkflowArchetypeID}
	checkTasks := func(n int) {
		r, err := store.GetHistoryTasks(ctx, &p.GetHistoryTasksRequest{ShardID: 51, TaskCategory: tasks.CategoryTransfer, InclusiveMinTaskKey: tasks.NewImmediateKey(1), ExclusiveMaxTaskKey: tasks.NewImmediateKey(20), BatchSize: 20})
		require.NoError(t, err)
		require.Len(t, r.Tasks, n)
		for i, v := range r.Tasks {
			require.EqualValues(t, i+1, v.Key.TaskID)
			require.Equal(t, payload(byte(i+1)).Data, v.Blob.Data)
		}
	}
	history := func(id string, count int) {
		token, err := proto.Marshal(&pb.HistoryBranch{TreeId: id, BranchId: id})
		require.NoError(t, err)
		r, err := store.ReadHistoryBranch(ctx, &p.InternalReadHistoryBranchRequest{ShardID: 51, BranchToken: token, BranchID: id, MinNodeID: 1, MaxNodeID: 20, PageSize: 10})
		require.NoError(t, err)
		require.Len(t, r.Nodes, count)
		for i, n := range r.Nodes {
			require.EqualValues(t, i+1, n.TransactionID)
			require.Equal(t, payload(byte(i+1)).Data, n.Events.Data)
		}
	}
	run("update")
	old, err := get(a)
	require.NoError(t, err)
	require.EqualValues(t, 2, old.DBRecordVersion)
	require.Equal(t, payload(2).Data, old.State.ActivityInfos[10].Data)
	require.Len(t, old.State.BufferedEvents, 1)
	require.Equal(t, payload(9).Data, old.State.BufferedEvents[0].Data)
	history(a, 2)
	checkTasks(2)
	run("reuse")
	old, err = get(a)
	require.NoError(t, err)
	require.EqualValues(t, 3, old.DBRecordVersion)
	require.Empty(t, old.State.ActivityInfos)
	require.Empty(t, old.State.BufferedEvents)
	history(a, 3)
	history(b, 1)
	checkTasks(4)
	current, err := store.GetCurrentExecution(ctx, cur)
	require.NoError(t, err)
	require.Equal(t, b, current.RunID)
	next, err := get(b)
	require.NoError(t, err)
	require.EqualValues(t, 1, next.DBRecordVersion)
	require.Equal(t, ib.Data, next.State.ExecutionInfo.Data)
	state = &pb.WorkflowExecutionState{RunId: b, State: enums.WORKFLOW_EXECUTION_STATE_COMPLETED, Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED}
	sb, err = ser.WorkflowExecutionStateToBlob(state)
	require.NoError(t, err)
	update := &p.InternalUpdateWorkflowExecutionRequest{ShardID: 51, RangeID: 6, ArchetypeID: chasm.WorkflowArchetypeID, Mode: p.UpdateWorkflowModeUpdateCurrent, UpdateWorkflowMutation: p.InternalWorkflowMutation{NamespaceID: ns, WorkflowID: wf, RunID: b, ExecutionInfo: info, ExecutionInfoBlob: ib, ExecutionState: state, ExecutionStateBlob: sb, DBRecordVersion: 2, NextEventID: 3, LastWriteVersion: 6, Checksum: payload(7), Tasks: work(5)}, UpdateWorkflowNewEvents: []*p.InternalAppendHistoryNodesRequest{event(b, 2)}}
	require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, update), new(*p.ShardOwnershipLostError))
	history(b, 2)
	checkTasks(4)
	update.RangeID = 7
	require.NoError(t, store.UpdateWorkflowExecution(ctx, update))
	require.ErrorAs(t, store.UpdateWorkflowExecution(ctx, update), new(*p.WorkflowConditionFailedError))
	checkTasks(5)
	run("cleanup")
	const c = "33333333-3333-4333-8333-333333333333"
	const d = "44444444-4444-4444-8444-444444444444"
	current, err = store.GetCurrentExecution(ctx, cur)
	require.NoError(t, err)
	require.Equal(t, d, current.RunID)
	continued, err := get(c)
	require.NoError(t, err)
	require.EqualValues(t, 2, continued.DBRecordVersion)
	closed, err := ser.WorkflowExecutionStateFromBlob(continued.State.ExecutionState)
	require.NoError(t, err)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW, closed.Status)
	successor, err := get(d)
	require.NoError(t, err)
	require.EqualValues(t, 1, successor.DBRecordVersion)
	history(c, 2)
	history(d, 1)
	timers := &p.GetHistoryTasksRequest{
		ShardID: 51, TaskCategory: tasks.CategoryTimer, BatchSize: 10,
		InclusiveMinTaskKey: tasks.NewKey(time.UnixMilli(1700000000122), 0),
		ExclusiveMaxTaskKey: tasks.NewKey(time.UnixMilli(1700000000124), 0),
	}
	scheduled, err := store.GetHistoryTasks(ctx, timers)
	require.NoError(t, err)
	require.Len(t, scheduled.Tasks, 1)
	require.EqualValues(t, 17, scheduled.Tasks[0].Key.TaskID)
	require.EqualValues(t, 1700000000123, scheduled.Tasks[0].Key.FireTime.UnixMilli())
	require.Equal(t, payload(17).Data, scheduled.Tasks[0].Blob.Data)
	const e = "55555555-5555-4555-8555-555555555555"
	packed, err := ser.ChasmNodeToBlob(&pb.ChasmNode{Metadata: &pb.ChasmNodeMetadata{}, Data: payload(21)})
	require.NoError(t, err)
	node := map[string]p.InternalChasmNode{"go": {CassandraBlob: packed}}
	s := &pb.WorkflowExecutionState{RunId: d, State: enums.WORKFLOW_EXECUTION_STATE_RUNNING, Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING}
	data, err := ser.WorkflowExecutionStateToBlob(s)
	require.NoError(t, err)
	opaque := &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{0xf8, 0x07, 1}}
	m := map[int64]*commonpb.DataBlob{9: opaque}
	snap := p.InternalWorkflowSnapshot{NamespaceID: ns, WorkflowID: wf, RunID: d, ExecutionInfo: info, ExecutionInfoBlob: ib, ExecutionState: s, ExecutionStateBlob: data, DBRecordVersion: 2, NextEventID: 2, LastWriteVersion: 6, Tasks: work(1), TimerInfos: map[string]*commonpb.DataBlob{"old": opaque}, ActivityInfos: m, ChildExecutionInfos: m, SignalInfos: m, RequestCancelInfos: m, ChasmNodes: node, SignalRequestedIDs: map[string]struct{}{a: {}}, Checksum: payload(1)}
	set := &p.InternalSetWorkflowExecutionRequest{ShardID: 51, RangeID: 7, ArchetypeID: chasm.WorkflowArchetypeID, SetWorkflowSnapshot: snap}
	require.NoError(t, store.SetWorkflowExecution(ctx, set))
	require.ErrorAs(t, store.SetWorkflowExecution(ctx, set), new(*p.WorkflowConditionFailedError))
	run("replace")
	checkTasks(2)
	verifyNode := func(id, path string, version int64, n byte) {
		r, err := get(id)
		require.NoError(t, err)
		require.Equal(t, version, r.DBRecordVersion)
		require.Len(t, r.State.ChasmNodes, 1)
		value, err := ser.ChasmNodeFromBlob(r.State.ChasmNodes[path].CassandraBlob)
		require.NoError(t, err)
		require.NotNil(t, value.Metadata)
		require.Equal(t, payload(n).Data, value.Data.Data)
		require.Empty(t, r.State.TimerInfos)
		require.Empty(t, r.State.ActivityInfos)
		require.Empty(t, r.State.SignalRequestedIDs)
	}
	verifyNode(d, "rust", 3, 22)
	closedBlob, err := ser.WorkflowExecutionStateToBlob(closed)
	require.NoError(t, err)
	reset := p.InternalWorkflowSnapshot{NamespaceID: ns, WorkflowID: wf, RunID: c, ExecutionInfo: info, ExecutionInfoBlob: ib, ExecutionState: closed, ExecutionStateBlob: closedBlob, DBRecordVersion: 3, NextEventID: 3, Tasks: work(3), ChasmNodes: node, Checksum: payload(3)}
	resolve := &p.InternalConflictResolveWorkflowExecutionRequest{ShardID: 51, RangeID: 6, Mode: p.ConflictResolveWorkflowModeBypassCurrent, ArchetypeID: chasm.WorkflowArchetypeID, ResetWorkflowSnapshot: reset}
	require.ErrorAs(t, store.ConflictResolveWorkflowExecution(ctx, resolve), new(*p.ShardOwnershipLostError))
	checkTasks(2)
	resolve.RangeID = 7
	require.NoError(t, store.ConflictResolveWorkflowExecution(ctx, resolve))
	require.ErrorAs(t, store.ConflictResolveWorkflowExecution(ctx, resolve), new(*p.WorkflowConditionFailedError))
	checkTasks(3)
	run("resolve")
	checkTasks(7)
	verifyNode(d, "changed", 4, 23)
	history(c, 4)
	history(d, 2)
	history(e, 1)
	current, err = store.GetCurrentExecution(ctx, cur)
	require.NoError(t, err)
	require.Equal(t, e, current.RunID)
	for runID, version := range map[string]int64{c: 5, e: 1} {
		row, err := get(runID)
		require.NoError(t, err)
		require.Equal(t, version, row.DBRecordVersion)
		require.Empty(t, row.State.ChasmNodes)
	}
	run("finish")
	scheduled, err = store.GetHistoryTasks(ctx, timers)
	require.NoError(t, err)
	require.Empty(t, scheduled.Tasks)
	for _, id := range []string{a, b, c, d, e} {
		_, err = get(id)
		require.ErrorAs(t, err, new(*serviceerror.NotFound))
		history(id, 0)
	}
	_, err = store.GetCurrentExecution(ctx, cur)
	require.ErrorAs(t, err, new(*serviceerror.NotFound))
	checkTasks(0)
	require.NoError(t, shard.AssertShardOwnership(ctx, &p.AssertShardOwnershipRequest{ShardID: 51, RangeID: 7}))
}
