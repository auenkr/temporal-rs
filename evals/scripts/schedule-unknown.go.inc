package scheduleinvariants

import (
	"context"
    "errors"
    "time"
    "strings"
    "go.temporal.io/server/common/metrics/metricstest"
    "go.temporal.io/api/workflowservice/v1"
	"fmt"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/serialization"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	vissql "go.temporal.io/server/common/persistence/visibility/store/sql"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/common/searchattribute"
	"go.uber.org/mock/gomock"
	"os"
	"testing"
)

func TestUnknownOracle(t *testing.T) {
	d := newTestDeps(t)
	logger := log.NewNoopLogger()
	reg := chasm.NewRegistry(logger)
	require.NoError(t, reg.Register(&chasm.CoreLibrary{}))
	require.NoError(t, reg.Register(scheduler.NewNilLibrary()))
	store, err := vissql.NewSQLVisibilityStore(config.SQL{PluginName: "postgres12", ConnectProtocol: "tcp", ConnectAddr: "127.0.0.1:5432", DatabaseName: "temporal_scanner_visibility_eval", User: "temporal", Password: "temporal", MaxConns: 2}, resolver.NewNoopResolver(), searchattribute.NewSystemProvider(), searchattribute.NewTestMapperProvider(nil), d.namespaceRegistry, reg, logger, metrics.NoopMetricsHandler, serialization.NewSerializer())
	require.NoError(t, err)
	defer store.Close()
	ctx, cancel := context.WithTimeout(context.Background(),30*time.Second)
	defer cancel()
	const name = "evals-schedule-unknown"
	const id = "11111111-1111-4111-8111-111111111111"
	d.namespaceRegistry.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{
		deletedNS("d", "deleted", testClusterName), softDeletedNS("s", "soft", testClusterName),
		globalNS("p", "passive", "other-cluster"), globalNS(id, name, testClusterName),
	})
	d.namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(name)).Return(namespace.ID(id), nil)
	d.visibilityManager.EXPECT().CountChasmExecutions(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, r *visibilityservice.CountChasmExecutionsRequest) (*visibilityservice.CountChasmExecutionsResponse, error) {
			defer cancel()
			require.Equal(t, name, r.Namespace)
			require.Equal(t, id, r.NamespaceId)
			result, err := store.CountChasmExecutions(ctx, r)
			require.NoError(t, err)
			require.Equal(t, int64(2), result.Count)
			require.NoError(t, os.WriteFile(os.Getenv("SCAN_ORACLE"), []byte(fmt.Sprintf("%d\n%s\n%s\n%s\n%d", r.ArchetypeId, r.Namespace, r.NamespaceId, r.Query, result.Count)), 0600))
			return &visibilityservice.CountChasmExecutionsResponse{Count: result.Count}, nil
		})
	require.ErrorIs(t, d.newActivities().ScanUnknownState(ctx), context.Canceled)
    d.namespaceRegistry.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{localNS(id,name,testClusterName)}).Times(2)
    d.namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(name)).Return(namespace.ID(id),nil).Times(2)
    rec:=metricstest.NewCaptureHandler()
    d.metricsHandler=rec
    capture:=rec.StartCapture()
    defer rec.StopCapture(capture)
    stuck,stop:=context.WithTimeout(context.Background(),30*time.Second)
    defer stop()
    var stuckQuery,nextQuery string
    d.visibilityManager.EXPECT().CountChasmExecutions(gomock.Any(),gomock.Any()).DoAndReturn(func(_ context.Context,r *visibilityservice.CountChasmExecutionsRequest)(*visibilityservice.CountChasmExecutionsResponse,error){
        defer stop()
        stuckQuery=r.Query
        result,err:=store.CountChasmExecutions(stuck,r)
        require.NoError(t,err)
        require.Equal(t,int64(1),result.Count)
        return &visibilityservice.CountChasmExecutionsResponse{Count:result.Count},nil
    })
    require.ErrorIs(t,d.newActivities().ScanStuckOpen(stuck),context.Canceled)
    overdue,finish:=context.WithTimeout(context.Background(),30*time.Second)
    defer finish()
    var ids []string
    d.visibilityManager.EXPECT().ListChasmExecutions(gomock.Any(),gomock.Any()).DoAndReturn(func(_ context.Context,r *visibilityservice.ListChasmExecutionsRequest)(*visibilityservice.ListChasmExecutionsResponse,error){
        nextQuery=r.Query
        require.EqualValues(t,100,r.PageSize)
        result,err:=store.ListChasmExecutions(overdue,r)
        require.NoError(t,err)
        page:=&visibilityservice.ListChasmExecutionsResponse{NextPageToken:result.NextPageToken}
        for _,row:=range result.Executions {page.Executions=append(page.Executions,chasmExec(row.WorkflowID))}
        if len(r.NextPageToken)>0 {require.Len(t,page.Executions,1);finish()} else {require.Len(t,page.Executions,100)}
        return page,nil
    }).Times(2)
    d.frontendClient.EXPECT().DescribeSchedule(gomock.Any(),gomock.Any()).DoAndReturn(func(_ context.Context,r *workflowservice.DescribeScheduleRequest,_ ...any)(*workflowservice.DescribeScheduleResponse,error){
        require.Equal(t,name,r.Namespace)
        ids=append(ids,r.ScheduleId)
        switch r.ScheduleId{
        case "schedule-109": return describeResp(true,0,0),nil
        case "schedule-108": return describeResp(false,0,0,pendingActionTime()),nil
        case "schedule-107": return describeResp(false,0,0,testNow.Add(-10*time.Minute)),nil
        case "schedule-106": return nil,errors.New("fixture")
        case "schedule-105": return describeResp(false,0,0),nil
        default:return describeResp(false,0,0,pendingActionTime(),overdueActionTime()),nil
        }
    }).Times(100)
    require.ErrorIs(t,d.newActivities().ScanOverdueNextActionTime(overdue),context.Canceled)
    snap:=capture.Snapshot()
    for key,want:=range map[string]int64{
        metrics.ScheduleInvariantsScannerStuckOpenCount.Name():1,
        metrics.ScheduleInvariantsScannerOverdueNextActionTimeCount.Name():96,
        metrics.ScheduleInvariantsScannerOverdueNextActionTimeStaleCandidateCount.Name():3,
        metrics.ScheduleInvariantsScannerOverdueNextActionTimeCapHitCount.Name():1,
    }{
        var sum int64
        for _,row:=range snap[key]{sum+=row.Value.(int64)}
        require.Equal(t,want,sum,key)
    }
    require.NoError(t,os.WriteFile(os.Getenv("SCAN_ORACLE")+".more",[]byte(strings.Join([]string{stuckQuery,nextQuery,strings.Join(ids,",")},"\n")),0600))
}
