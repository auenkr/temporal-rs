package build_ids

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	hlc "go.temporal.io/server/common/clock/hybrid_logical_clock"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	db "go.temporal.io/server/common/persistence/sql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/persistence/visibility/manager"
	vis "go.temporal.io/server/common/persistence/visibility/store/sql"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/searchattribute"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"os"
	"strings"
	"testing"
	"time"
)

const scanID = "11111111-1111-4111-8111-111111111111"
const scanNS = "evals-schedule-unknown"

func scanDetail() *pb.NamespaceDetail {
	return &pb.NamespaceDetail{ReplicationConfig: &pb.NamespaceReplicationConfig{ActiveClusterName: "active", Clusters: []string{"active"}}, Info: &pb.NamespaceInfo{Id: scanID, Name: scanNS, State: 1}, Config: &pb.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}}
}

func TestBuildSeed(t *testing.T) {
	old := hlc.Zero(0)
	recent := &hlc.Clock{WallClock: time.Now().UnixMilli()}
	set := func(names ...string) *pb.CompatibleVersionSet {
		s := &pb.CompatibleVersionSet{}
		for _, id := range names {
			b := &pb.BuildId{Id: id, State: pb.STATE_ACTIVE, StateUpdateTimestamp: old, BecameDefaultTimestamp: old}
			switch id {
			case "deleted":
				b.State = pb.STATE_DELETED
			case "young":
				b.StateUpdateTimestamp = recent
			case "recent":
				b.BecameDefaultTimestamp = recent
			}
			s.BuildIds = append(s.BuildIds, b)
		}
		return s
	}
	data := &pb.TaskQueueUserData{VersioningData: &pb.VersioningData{VersionSets: []*pb.CompatibleVersionSet{
		set("deleted", "unused", "former-default"), set("used", "protected"), set("recent"), set("young"), set("old", "queue-default"),
	}}}
	hex := func(m proto.Message) string {
		v, e := proto.Marshal(m)
		require.NoError(t, e)
		return fmt.Sprintf("%x", v)
	}
	sql := fmt.Sprintf(`INSERT INTO namespaces VALUES(54321,uuid_send('%s'::uuid),'%s',1,decode('%s','hex'),'Proto3',false);
 INSERT INTO task_queue_user_data VALUES(uuid_send('%s'::uuid),'a',decode('%s','hex'),'Proto3',3),(uuid_send('%s'::uuid),'b',decode('%s','hex'),'Proto3',17);`, scanID, scanNS, hex(scanDetail()), scanID, hex(&pb.TaskQueueUserData{VersioningData: &pb.VersioningData{VersionSets: []*pb.CompatibleVersionSet{set("used", "queue-default")}}}), scanID, hex(data))
	require.NoError(t, os.WriteFile(os.Getenv("SCAN_ORACLE")+".sql", []byte(sql), 0600))
}
func TestBuildOracle(t *testing.T) {
	ctrl := gomock.NewController(t)
	logger := log.NewNoopLogger()
	cfg := config.SQL{PluginName: "postgres12", ConnectProtocol: "tcp", ConnectAddr: "127.0.0.1:5432", DatabaseName: "temporal_scanner_eval", User: "temporal", Password: "temporal", MaxConns: 2}
	ser := serialization.NewSerializer()
	factory := db.NewFactory(cfg, resolver.NewNoopResolver(), "active", logger, metrics.NoopMetricsHandler, ser)
	ts, err := factory.NewTaskStore()
	require.NoError(t, err)
	defer ts.Close()
	ms, err := factory.NewMetadataStore()
	require.NoError(t, err)
	defer ms.Close()
	registry := namespace.NewMockRegistry(ctrl)
	ns := scanDetail()
	registry.EXPECT().GetNamespaceByID(namespace.ID(scanID)).Return(namespace.NewNamespaceForTest(ns.Info, ns.Config, false, ns.ReplicationConfig, 0), nil).AnyTimes()
	cfg.DatabaseName = "temporal_scanner_visibility_eval"
	store, err := vis.NewSQLVisibilityStore(cfg, resolver.NewNoopResolver(), searchattribute.NewSystemProvider(), searchattribute.NewTestMapperProvider(nil), registry, nil, logger, metrics.NoopMetricsHandler, ser)
	require.NoError(t, err)
	defer store.Close()
	var report strings.Builder
	for _, mode := range []string{"normal", "ignore", "resume"} {
		counter := manager.NewMockVisibilityManager(ctrl)
		matching := matchingservicemock.NewMockMatchingServiceClient(ctrl)
		counter.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(ctx context.Context, r *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
			result, e := store.CountWorkflowExecutions(ctx, r)
			if e != nil {
				return nil, e
			}
			fmt.Fprintf(&report, "%s %s %d\n", mode, r.Query, result.Count)
			return &manager.CountWorkflowExecutionsResponse{Count: result.Count}, nil
		})
		matching.EXPECT().UpdateWorkerBuildIdCompatibility(gomock.Any(), gomock.Any()).Times(1).DoAndReturn(func(_ context.Context, r *matchingservice.UpdateWorkerBuildIdCompatibilityRequest, _ ...grpc.CallOption) (*matchingservice.UpdateWorkerBuildIdCompatibilityResponse, error) {
			op := r.GetRemoveBuildIds()
			fmt.Fprintf(&report, "%s %s %s %d %s\n", mode, r.NamespaceId, r.TaskQueue, op.KnownUserDataVersion, strings.Join(op.BuildIds, ","))
			return &matchingservice.UpdateWorkerBuildIdCompatibilityResponse{}, nil
		})
		a := NewActivities(logger, persistence.NewTaskManager(ts, ser), persistence.NewMetadataManagerImpl(ms, ser, logger, "active"), counter, registry, matching, "active", dynamicconfig.GetDurationPropertyFn(time.Hour), dynamicconfig.GetFloatPropertyFn(1000))
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()
		recorder := heartbeatRecordingInterceptor{T: t}
		env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{&recorder}})
		if mode == "resume" {
			env.SetHeartbeatDetails(heartbeatDetails{TaskQueueNextPageToken: []byte(`{"LastTaskQueueName":"a"}`)})
		}
		env.RegisterActivity(a)
		_, err = env.ExecuteActivity(a.ScavengeBuildIds, BuildIdScavangerInput{NamespaceListPageSize: 1, TaskQueueListPageSize: 1, IgnoreRetentionTime: mode == "ignore"})
		require.NoError(t, err)
		require.NotEmpty(t, recorder.recordedHeartbeats)
	}
	require.NoError(t, os.WriteFile(os.Getenv("SCAN_ORACLE"), []byte(report.String()), 0600))
}
