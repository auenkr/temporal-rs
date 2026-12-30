package executions

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/stretchr/testify/require"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/adminservicemock/v1"
	enum "go.temporal.io/server/api/enums/v1"
	hist "go.temporal.io/server/api/history/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsregistry"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/quotas"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"os"
	"strings"
	"testing"
	"time"
)

const fixtureID = "11111111-1111-4111-8111-111111111111"
const fixtureName = "evals-schedule-unknown"

var fixtures = []string{"clean", "bounds", "expired", "buffer", "missing", "empty", "running-old", "absent", "later-only", "gap", "bad-token", "alternate"}

func ids(i int) (int32, string, string) {
	return int32(i%2 + 1), "execution-read-" + fixtures[i], fmt.Sprintf("22222222-2222-4222-8222-%012d", i+1)
}
func detail() *pb.NamespaceDetail {
	return &pb.NamespaceDetail{Info: &pb.NamespaceInfo{Id: fixtureID, Name: fixtureName, State: 1}, Config: &pb.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}, ReplicationConfig: &pb.NamespaceReplicationConfig{ActiveClusterName: "active", Clusters: []string{"active"}}}
}
func TestExecutionSeed(t *testing.T) {
	var script strings.Builder
	var keys [][]any
	encode := func(m proto.Message) string {
		data, err := proto.Marshal(m)
		require.NoError(t, err)
		return fmt.Sprintf("decode('%x','hex')", data)
	}
	fmt.Fprintf(&script, "INSERT INTO namespaces VALUES(54321,uuid_send('%s'::uuid),'%s',1,%s,'Proto3',false);\n", fixtureID, fixtureName, encode(detail()))
	for i, kind := range fixtures {
		shard, wf, run := ids(i)
		keys = append(keys, []any{shard, wf, run})
		version := &hist.VersionHistory{Items: []*hist.VersionHistoryItem{{EventId: 5, Version: 1}}}
		info := &pb.WorkflowExecutionInfo{NamespaceId: fixtureID, WorkflowId: wf, VersionHistories: &hist.VersionHistories{Histories: []*hist.VersionHistory{version}}, LastUpdateTime: timestamppb.New(time.Now().Add(-100 * 24 * time.Hour))}
		state := &pb.WorkflowExecutionState{RunId: run, State: enum.WORKFLOW_EXECUTION_STATE_RUNNING}
		switch kind {
		case "expired", "buffer", "missing", "empty":
			state.State = enum.WORKFLOW_EXECUTION_STATE_COMPLETED
			if kind == "buffer" {
				info.LastUpdateTime = timestamppb.New(time.Now().Add(-48 * time.Hour))
			}
			if kind == "missing" {
				info.LastUpdateTime = nil
			}
			if kind == "empty" {
				version.Items = nil
			}
		}
		token, err := proto.Marshal(&pb.HistoryBranch{TreeId: run, BranchId: run})
		require.NoError(t, err)
		version.BranchToken = token
		if kind == "bad-token" {
			version.BranchToken = []byte{0xff}
		}
		if kind == "alternate" {
			info.VersionHistories.Histories = []*hist.VersionHistory{{}, version}
			info.VersionHistories.CurrentVersionHistoryIndex = 1
		}
		var nodes []int64
		switch kind {
		case "clean":
			nodes = []int64{1}
		case "gap":
			nodes = []int64{1, 5}
		case "later-only":
			nodes = []int64{2}
		}
		for _, id := range nodes {
			batch := &history.History{Events: []*history.HistoryEvent{{EventId: id, Version: 1}}}
			fmt.Fprintf(&script, "INSERT INTO history_node VALUES(%d,uuid_send('%s'::uuid),uuid_send('%s'::uuid),%d,-1,0,%s,'Proto3');\n", shard, run, run, id, encode(batch))
		}
		prefix := fmt.Sprintf("%d,uuid_send('%s'::uuid),'%s',uuid_send('%s'::uuid)", shard, fixtureID, wf, run)
		fmt.Fprintf(&script, "INSERT INTO executions VALUES(%s,6,1,%s,'Proto3',%s,'Proto3',1);\n", prefix, encode(info), encode(state))
		if kind == "bounds" || kind == "clean" {
			for _, id := range []int64{0, 1, 5, 6} {
				if kind == "clean" && (id == 0 || id == 6) {
					continue
				}
				for _, table := range []string{"activity_info_maps", "child_execution_info_maps", "request_cancel_info_maps", "signal_info_maps"} {
					fmt.Fprintf(&script, "INSERT INTO %s VALUES(%s,%d,decode('','hex'),'Proto3');\n", table, prefix, id)
				}
				fmt.Fprintf(&script, "INSERT INTO timer_info_maps VALUES(%s,'t%d',%s,'Proto3');\n", prefix, id, encode(&pb.TimerInfo{StartedEventId: id}))
			}
		} else if i < 7 {
			fmt.Fprintf(&script, "INSERT INTO signal_info_maps VALUES(%s,6,decode('','hex'),'Proto3');\n", prefix)
		}
	}
	path := os.Getenv("SCAN_ORACLE")
	data, err := json.Marshal(keys)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path+".keys", data, 0600))
	require.NoError(t, os.WriteFile(path+".sql", []byte(script.String()), 0600))
}
func TestExecutionOracle(t *testing.T) {
	host := quotas.NewDefaultOutgoingRateLimiter(func() float64 { return 2 })
	var limits []quotas.RateLimiter
	for range 3 {
		limits = append(limits, quotas.NewMultiRateLimiter([]quotas.RateLimiter{
			quotas.NewDefaultOutgoingRateLimiter(func() float64 { return 1 }), host,
		}))
	}
	now := time.Now()
	var decisions []bool
	for _, i := range []int{0, 0, 1, 2} {
		decisions = append(decisions, limits[i].AllowN(now, 1))
	}
	require.Equal(t, []bool{true, false, true, false}, decisions)
	require.True(t, limits[2].AllowN(now.Add(time.Second), 1))
	t.Log("shared host, per-shard decisions", decisions)
	logger := log.NewNoopLogger()
	ser := serialization.NewSerializer()
	factory := sql.NewFactory(config.SQL{PluginName: "postgres12", DatabaseName: "temporal_scanner_eval", ConnectAddr: "127.0.0.1:5432", ConnectProtocol: "tcp", User: "temporal", Password: "temporal", MaxConns: 3}, resolver.NewNoopResolver(), "active", logger, metrics.NoopMetricsHandler, ser)
	defer factory.Close()
	store, err := factory.NewExecutionStore()
	require.NoError(t, err)
	manager := persistence.NewExecutionManager(store, ser, nil, logger, func() int { return 4 << 20 }, func() bool { return false })
	defer manager.Close()
	ctx := context.Background()
	_, err = manager.ListConcreteExecutions(ctx, &persistence.ListConcreteExecutionsRequest{ShardID: 1, PageSize: 100})
	var unsupported *serviceerror.Unimplemented
	require.ErrorAs(t, err, &unsupported)
	ctrl := gomock.NewController(t)
	registry := namespace.NewMockRegistry(ctrl)
	ns := detail()
	registry.EXPECT().GetNamespaceByID(namespace.ID(fixtureID)).Return(namespace.NewNamespaceForTest(ns.Info, ns.Config, false, ns.ReplicationConfig, 0), nil).AnyTimes()
	admin := adminservicemock.NewMockAdminServiceClient(ctrl)
	for _, change := range []string{"Missing", "Transient", "Extended"} {
		store := nsregistry.NewMockPersistence(ctrl)
		req := &persistence.GetNamespaceRequest{ID: fixtureID}
		read := store.EXPECT().GetNamespace(gomock.Any(), req)
		switch change {
		case "Missing":
			read.Return(nil, serviceerror.NewNamespaceNotFound(fixtureID)).MinTimes(1)
		case "Transient":
			read.Return(nil, serviceerror.NewUnavailable("metadata outage")).Times(2)
		case "Extended":
			longer := detail()
			longer.Config.Retention = durationpb.New(20 * 24 * time.Hour)
			read.Return(&persistence.GetNamespaceResponse{Namespace: longer, NotificationVersion: 2}, nil).Times(1)
		}
		live := nsregistry.NewRegistry(store, false, "active", dynamicconfig.GetDurationPropertyFn(time.Hour),
			dynamicconfig.GetBoolPropertyFn(false), metrics.NoopMetricsHandler, logger, namespace.NewDefaultReplicationResolverFactory(), nsregistry.DefaultNamespaceStateChanged)
		probe := &task{executionManager: manager, ctx: ctx, logger: logger, registry: live, adminClient: adminservicemock.NewMockAdminServiceClient(ctrl), executionDataDurationBuffer: dynamicconfig.GetDurationPropertyFn(90 * 24 * time.Hour), enableHistoryEventIDValidator: dynamicconfig.GetBoolPropertyFn(true)}
		var report strings.Builder
		for i := range fixtures {
			shard, wf, run := ids(i)
			probe.shardID = shard
			result, err := manager.GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{ShardID: shard, NamespaceID: fixtureID, WorkflowID: wf, RunID: run})
			require.NoError(t, err)
			state := &MutableState{WorkflowMutableState: result.State}
			findings := probe.validate(state)
			require.NoError(t, probe.handleFailures(state, findings))
			var tags []string
			for _, finding := range findings {
				tags = append(tags, finding.failureType)
			}
			if fixtures[i] == "expired" || fixtures[i] == "buffer" {
				want := "history_event_id_validator"
				if change == "Extended" {
					want = "mutable_state_validator_signal"
				}
				require.Equal(t, []string{want}, tags)
			}
			fmt.Fprintf(&report, "%d %s %s false %s\n", shard, wf, run, strings.Join(tags, ","))
		}
		t.Log(change, report.String())
		require.NoError(t, os.WriteFile(os.Getenv("SCAN_ORACLE")+"."+change, []byte(report.String()), 0600))
	}
	for _, deep := range []bool{false, true} {
		var removed string
		admin.EXPECT().DeleteWorkflowExecution(gomock.Any(), gomock.Any()).Times(1).DoAndReturn(func(_ context.Context, r *adminservice.DeleteWorkflowExecutionRequest, _ ...grpc.CallOption) (*adminservice.DeleteWorkflowExecutionResponse, error) {
			require.Equal(t, fixtureName, r.Namespace)
			require.Equal(t, chasm.WorkflowArchetype, r.Archetype)
			_, wf, run := ids(2)
			require.Equal(t, wf, r.Execution.WorkflowId)
			require.Equal(t, run, r.Execution.RunId)
			removed = run
			return &adminservice.DeleteWorkflowExecutionResponse{}, nil
		})
		var report strings.Builder
		for i := range fixtures {
			shard, wf, run := ids(i)
			result, err := manager.GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{ShardID: shard, NamespaceID: fixtureID, WorkflowID: wf, RunID: run})
			require.NoError(t, err)
			scan := &task{executionManager: manager, ctx: ctx, logger: logger, registry: registry, adminClient: admin, shardID: shard, executionDataDurationBuffer: dynamicconfig.GetDurationPropertyFn(90 * 24 * time.Hour), enableHistoryEventIDValidator: dynamicconfig.GetBoolPropertyFn(deep)}
			state := &MutableState{WorkflowMutableState: result.State}
			findings := scan.validate(state)
			if fixtures[i] == "expired" {
				require.Len(t, findings, 1)
				for _, fault := range []error{serviceerror.NewNamespaceNotFound(fixtureID), serviceerror.NewUnavailable("metadata outage")} {
					store := nsregistry.NewMockPersistence(ctrl)
					req := &persistence.GetNamespaceRequest{ID: fixtureID}
					gomock.InOrder(
						store.EXPECT().GetNamespace(gomock.Any(), req).Return(nil, fault),
						store.EXPECT().GetNamespace(gomock.Any(), req).Return(&persistence.GetNamespaceResponse{Namespace: detail(), NotificationVersion: 1}, nil),
					)
					live := nsregistry.NewRegistry(store, false, "active", dynamicconfig.GetDurationPropertyFn(time.Hour),
						dynamicconfig.GetBoolPropertyFn(false), metrics.NoopMetricsHandler, logger, namespace.NewDefaultReplicationResolverFactory(), nsregistry.DefaultNamespaceStateChanged)
					recorder := adminservicemock.NewMockAdminServiceClient(ctrl)
					probe := &task{ctx: ctx, logger: logger, registry: live, adminClient: recorder}
					// A cold ID read after validation goes through Go's real registry.
					require.NoError(t, probe.handleFailures(state, findings))
					_, err := live.RefreshNamespaceById(namespace.ID(fixtureID))
					require.NoError(t, err)
					recorder.EXPECT().DeleteWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r *adminservice.DeleteWorkflowExecutionRequest, _ ...grpc.CallOption) (*adminservice.DeleteWorkflowExecutionResponse, error) {
						require.Equal(t, fixtureName, r.Namespace)
						require.Equal(t, chasm.WorkflowArchetype, r.Archetype)
						require.Equal(t, wf, r.Execution.WorkflowId)
						require.Equal(t, run, r.Execution.RunId)
						return &adminservice.DeleteWorkflowExecutionResponse{}, nil
					})
					require.NoError(t, probe.handleFailures(state, findings))
					t.Logf("registry persistence %T suppressed, one exact mock request after refresh", fault)
				}
				for _, lookupErr := range []error{serviceerror.NewNotFound("gone"), serviceerror.NewNamespaceNotFound(fixtureID), serviceerror.NewInternal("retry")} {
					missing := namespace.NewMockRegistry(ctrl)
					missing.EXPECT().GetNamespaceByID(namespace.ID(fixtureID)).Return(nil, lookupErr).Times(1)
					probe := &task{ctx: ctx, logger: logger, registry: missing, adminClient: adminservicemock.NewMockAdminServiceClient(ctrl)}
					err := probe.handleFailures(state, findings)
					if _, retry := lookupErr.(*serviceerror.Internal); retry {
						require.ErrorIs(t, err, lookupErr)
					} else {
						require.NoError(t, err)
					}
					t.Logf("post-validation lookup %T returned %v without Admin", lookupErr, err)
				}
			}
			if deep && fixtures[i] == "absent" {
				stale := proto.Clone(result.State).(*pb.WorkflowMutableState)
				stale.ExecutionState.RunId = "33333333-3333-4333-8333-333333333333"
				res, err := NewHistoryEventIDValidator(shard, manager).Validate(ctx, &MutableState{WorkflowMutableState: stale})
				require.NoError(t, err)
				require.Empty(t, res)
			}
			require.NoError(t, scan.handleFailures(state, findings))
			var tags []string
			for _, f := range findings {
				tags = append(tags, f.failureType)
			}
			fmt.Fprintf(&report, "%d %s %s %t %s\n", shard, wf, run, removed == run, strings.Join(tags, ","))
		}
		path := os.Getenv("SCAN_ORACLE")
		if deep {
			path += ".deep"
			t.Log(report.String())
			require.GreaterOrEqual(t, strings.Count(report.String(), "history_event_id_validator"), 3)
		}
		require.NoError(t, os.WriteFile(path, []byte(report.String()), 0600))
	}
}
