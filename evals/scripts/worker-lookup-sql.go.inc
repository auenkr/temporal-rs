package deletenamespace

import (
    "encoding/json"
    "os"
    "testing"

    "github.com/stretchr/testify/require"
    "go.temporal.io/sdk/temporal"
    p "go.temporal.io/server/api/persistence/v1"
    "go.temporal.io/server/common/cluster"
    "go.temporal.io/server/common/config"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/metrics"
    "go.temporal.io/server/common/namespace"
    "go.temporal.io/server/common/persistence"
    "go.temporal.io/server/common/persistence/serialization"
    "go.temporal.io/server/common/persistence/sql"
    _ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
    "go.temporal.io/server/common/resolver"
    "go.uber.org/mock/gomock"
)

func TestWorkerLookupSQL(t *testing.T) {
    require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
    logger := log.NewNoopLogger()
    serializer := serialization.NewSerializer()
    manager := func(current string) persistence.MetadataManager {
        factory := sql.NewFactory(config.SQL{
            PluginName:"postgres12", DatabaseName:"worker_lookup", User:"temporal", Password:"temporal",
            ConnectAddr:"127.0.0.1:5432", ConnectProtocol:"tcp", MaxConns:3, MaxIdleConns:1,
        }, resolver.NewNoopResolver(), current, logger, metrics.NoopMetricsHandler, serializer)
        t.Cleanup(factory.Close)
        store, err := factory.NewMetadataStore()
        require.NoError(t,err)
        return persistence.NewMetadataManagerImpl(store,serializer,logger,current)
    }
    const globalID = "10000000-0000-4000-8000-000000000001"
    const localID = "10000000-0000-4000-8000-000000000002"
    const missingID = "10000000-0000-4000-8000-000000000003"
    seed := manager("west")
    for _, row := range []struct{id,name string; version int64}{
        {globalID,"fixture-global",1}, {localID,"fixture-local",0},
    } {
        _, err := seed.CreateNamespace(t.Context(), &persistence.CreateNamespaceRequest{
            IsGlobalNamespace:row.version!=0,
            Namespace:&p.NamespaceDetail{
                Info:&p.NamespaceInfo{Id:row.id,Name:row.name},
                Config:&p.NamespaceConfig{},
                ReplicationConfig:&p.NamespaceReplicationConfig{ActiveClusterName:"west",Clusters:[]string{"west","east"}},
                FailoverVersion:row.version,
            },
        })
        require.NoError(t,err)
    }
    var trace []map[string]any
    for _, current := range []string{"west","east","removed"} {
        clusters := cluster.NewMockMetadata(gomock.NewController(t))
        clusters.EXPECT().GetCurrentClusterName().Return(current).AnyTimes()
        activity := &localActivities{metadataManager:manager(current),clusterMetadata:clusters,
            replicationResolverFactory:namespace.NewDefaultReplicationResolverFactory()}
        check := func(id,name string,allowed bool) {
            info, err := activity.GetNamespaceInfoActivity(t.Context(),namespace.ID(id),namespace.Name(name))
            var expected any = info
            if id==missingID || name=="fixture-missing" {
                var app *temporal.ApplicationError
                require.ErrorAs(t,err,&app)
                require.Equal(t,"InvalidArgument",app.Type())
                require.True(t,app.NonRetryable())
                require.NotNil(t,app.Unwrap())
                expected=map[string]any{"type":app.Type(),"message":app.Message(),"permanent":app.NonRetryable(),"cause":app.Unwrap().Error()}
            } else {
                require.NoError(t,err)
                require.Equal(t,current,info.CurrentCluster)
                require.Equal(t,allowed,info.CanDeleteFromCurrentCluster)
                if id==localID || name=="fixture-local" {
                    require.Equal(t,localID,string(info.NamespaceID))
                    require.Equal(t,"fixture-local",string(info.Namespace))
                } else {
                    require.Equal(t,globalID,string(info.NamespaceID))
                    require.Equal(t,"fixture-global",string(info.Namespace))
                }
            }
            trace=append(trace,map[string]any{"cluster":current,"id":id,"name":name,"expected":expected})
        }
        check(globalID,"",current!="east")
        check("","fixture-global",current!="east")
        if current=="east" {
            check(localID,"",true)
            check("","fixture-local",true)
            check(missingID,"",false)
            check("","fixture-missing",false)
        }
    }
    require.Len(t,trace,10)
    data, err := json.MarshalIndent(trace,"","  ")
    require.NoError(t,err)
    require.NoError(t,os.WriteFile(os.Getenv("LOOKUP_TRACE"),data,0600))
}
