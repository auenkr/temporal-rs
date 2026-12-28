package deletenamespace

import (
    "context"
    "encoding/json"
    "os"
    "strconv"
    "testing"

    "github.com/stretchr/testify/mock"
    "github.com/stretchr/testify/require"
    "go.temporal.io/api/serviceerror"
    "go.temporal.io/server/common/cluster"
    "go.temporal.io/server/common/headers"
    "go.temporal.io/sdk/temporal"
    "go.temporal.io/sdk/testsuite"
    p "go.temporal.io/server/api/persistence/v1"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/namespace"
    "go.temporal.io/server/common/persistence"
    "go.temporal.io/server/common/primitives"
    "go.uber.org/mock/gomock"
)

func TestParentValidation(t *testing.T) {
    data, err := os.ReadFile(os.Getenv("VALIDATION_CASES"))
    require.NoError(t, err)
    var cases [][]any
    require.NoError(t, json.Unmarshal(data, &cases))
    out, err := os.Create(os.Getenv("VALIDATION_TRACE"))
    require.NoError(t, err)
    defer out.Close()
    for _, row := range cases {
        scenario := row[0].(string)
        t.Run(scenario, func(t *testing.T) {
            var suite testsuite.WorkflowTestSuite
            env := suite.NewTestWorkflowEnvironment()
            trace := [][]string{}
            record := func(args ...string) { trace = append(trace,args) }
            ctrl := gomock.NewController(t)
            store := persistence.NewMockMetadataManager(ctrl)
            clusters := cluster.NewMockMetadata(ctrl)
            clusters.EXPECT().GetCurrentClusterName().Return("west").AnyTimes()
            if scenario!="empty" && scenario!="both" {
                store.EXPECT().GetNamespace(gomock.Any(),gomock.Any()).DoAndReturn(func(ctx context.Context,req *persistence.GetNamespaceRequest)(*persistence.GetNamespaceResponse,error){
                    record("read",headers.GetCallerInfo(ctx).CallerName,req.ID,req.Name)
                    d := &p.NamespaceDetail{Info:&p.NamespaceInfo{Id:"abcde123",Name:"test"}, FailoverVersion:1, ReplicationConfig:&p.NamespaceReplicationConfig{ActiveClusterName:"west",Clusters:[]string{"west","east"}}}
                    switch scenario {
                    case "system-name": d.Info.Name=string(primitives.SystemLocalNamespace)
                    case "system-id": d.Info.Id=string(primitives.SystemNamespaceID)
                    case "passive": d.ReplicationConfig.ActiveClusterName="east"
                    case "resolver-allows": d.ReplicationConfig.ActiveClusterName="east"; d.FailoverVersion=0
                    case "removed": d.ReplicationConfig.ActiveClusterName="east"; d.ReplicationConfig.Clusters=[]string{"east"}
                    case "renamed": d.Info.Name="renamed"
                    case "local-no-config": d.FailoverVersion=0; d.ReplicationConfig=nil
                    case "global-no-config": d.ReplicationConfig=nil
                    case "lookup-missing-name": return nil,serviceerror.NewNamespaceNotFound(req.Name)
                    case "lookup-missing-id": return nil,serviceerror.NewNamespaceNotFound(req.ID)
                    case "lookup-generic": return nil,serviceerror.NewNotFound("generic")
                    case "lookup-unavailable": return nil,serviceerror.NewUnavailable("offline")
                    case "lookup-nil-detail": d=nil
                    case "lookup-nil-info": d.Info=nil
                    case "lookup-empty-id": d.Info.Id=""
                    }
                    return &persistence.GetNamespaceResponse{Namespace:d,IsGlobalNamespace:scenario=="resolver-allows"},nil
                })
            }
            endpoints := persistence.NewMockNexusEndpointManager(ctrl)
            endpoints.EXPECT().ListNexusEndpoints(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req *persistence.ListNexusEndpointsRequest) (*persistence.ListNexusEndpointsResponse,error) {
                record("page",string(req.NextPageToken))
                target := "other"
                var next []byte
                if len(req.NextPageToken)==0 { next=[]byte("second") }
                if scenario=="nexus-first" || (scenario=="nexus-second" && len(req.NextPageToken)>0) { target="abcde123" }
                spec := &p.NexusEndpointSpec{Name:"endpoint", Target:&p.NexusEndpointTarget{Variant:&p.NexusEndpointTarget_Worker_{Worker:&p.NexusEndpointTarget_Worker{NamespaceId:target}}}}
                return &persistence.ListNexusEndpointsResponse{Entries:[]*p.NexusEndpointEntry{{Endpoint:&p.NexusEndpoint{Spec:spec}}},NextPageToken:next},nil
            }).AnyTimes()
            a := &localActivities{
                metadataManager:store, clusterMetadata:clusters, replicationResolverFactory:namespace.NewDefaultReplicationResolverFactory(),
                nexusEndpointManager:endpoints, logger:log.NewNoopLogger(),
                protectedNamespaces:func() []string { if scenario=="protected" { return []string{"test"} }; return nil },
                allowDeleteNamespaceIfNexusEndpointTarget:func() bool { return scenario=="bypass" },
                nexusEndpointListDefaultPageSize:func() int { return 1 },
            }
            env.OnActivity(a.GetNamespaceInfoActivity,mock.Anything,mock.Anything,mock.Anything).Return(func(ctx context.Context,id namespace.ID,n namespace.Name)(getNamespaceInfoResult,error){
                record("info",string(id),string(n))
                info,err:=a.GetNamespaceInfoActivity(headers.SetCallerName(ctx,"inherited"),id,n)
                if err!=nil {
                    // Capture the original classification before bounding retryable fixture failures.
                    kind:=""
                    switch e:=err.(type) {
                    case *temporal.ApplicationError:
                        record("lookup-error",e.Type(),e.Message(),strconv.FormatBool(e.NonRetryable()),e.Unwrap().Error())
                        return info,err
                    case *serviceerror.Unavailable: kind="Unavailable"
                    case *serviceerror.NotFound: kind="NotFound"
                    }
                    record("lookup-error",kind,err.Error(),"false","")
                    return info,temporal.NewNonRetryableApplicationError("stop","LookupStop",nil)
                }
                data,_:=json.Marshal(info.Clusters)
                record("resolved",string(info.NamespaceID),string(info.Namespace),string(data),info.CurrentCluster,info.ActiveCluster,strconv.FormatBool(info.CanDeleteFromCurrentCluster))
                // Retain the prior custom resolver disagreement test after recording the default.
                if scenario=="resolver-denies" {info.CanDeleteFromCurrentCluster=false}
                return info,nil
            })
            env.OnActivity(a.ValidateProtectedNamespacesActivity,mock.Anything,mock.Anything).Return(func(ctx context.Context,n namespace.Name)error{
                record("protected",string(n)); return a.ValidateProtectedNamespacesActivity(ctx,n)
            })
            env.OnActivity(a.ValidateNexusEndpointsActivity,mock.Anything,mock.Anything,mock.Anything).Return(func(ctx context.Context,id namespace.ID,n namespace.Name)error{
                record("nexus",string(id),string(n)); return a.ValidateNexusEndpointsActivity(ctx,id,n)
            })
            reached := false
            env.OnActivity(a.MarkNamespaceDeletedActivity,mock.Anything,mock.Anything).Return(func(_ context.Context,n namespace.Name)error{
                reached=true; record("mark",string(n)); return temporal.NewNonRetryableApplicationError("stop","Boundary",nil)
            })
            env.ExecuteWorkflow(DeleteNamespaceWorkflow,DeleteNamespaceWorkflowParams{NamespaceID:namespace.ID(row[1].(string)),Namespace:namespace.Name(row[2].(string))})
            require.Equal(t,row[3].(bool),reached)
            var app *temporal.ApplicationError
            require.ErrorAs(t,env.GetWorkflowError(),&app)
            require.True(t,app.NonRetryable())
            record("error",app.Type(),app.Message())
            require.NoError(t,json.NewEncoder(out).Encode(trace))
        })
    }
}
