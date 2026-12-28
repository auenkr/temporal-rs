package scheduleinvariants

import (
	"context"
    "go.temporal.io/server/chasm"
    "go.temporal.io/server/chasm/lib/scheduler"
    "go.temporal.io/server/common/config"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/metrics"
    "go.temporal.io/server/common/resolver"
    "go.temporal.io/server/common/searchattribute"
    "go.temporal.io/server/common/persistence/serialization"
    _ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
    vissql "go.temporal.io/server/common/persistence/visibility/store/sql"
	"fmt"
	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/visibilityservice/v1"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"os"
	"testing"
)

func TestUnknownOracle(t *testing.T) {
	d := newTestDeps(t)
    logger:=log.NewNoopLogger()
    reg:=chasm.NewRegistry(logger)
    require.NoError(t,reg.Register(&chasm.CoreLibrary{}))
    require.NoError(t,reg.Register(scheduler.NewNilLibrary()))
    store,err:=vissql.NewSQLVisibilityStore(config.SQL{PluginName:"postgres12",ConnectProtocol:"tcp",ConnectAddr:"127.0.0.1:5432",DatabaseName:"temporal_scanner_visibility_eval",User:"temporal",Password:"temporal",MaxConns:2},resolver.NewNoopResolver(),searchattribute.NewSystemProvider(),searchattribute.NewTestMapperProvider(nil),d.namespaceRegistry,reg,logger,metrics.NoopMetricsHandler,serialization.NewSerializer())
    require.NoError(t,err)
    defer store.Close()
	ctx, cancel := context.WithCancel(context.Background())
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
            result,err:=store.CountChasmExecutions(ctx,r)
            require.NoError(t,err)
            require.Equal(t,int64(2),result.Count)
			require.NoError(t, os.WriteFile(os.Getenv("SCAN_ORACLE"), []byte(fmt.Sprintf("%d\n%s\n%s\n%s\n%d", r.ArchetypeId, r.Namespace, r.NamespaceId, r.Query, result.Count)), 0600))
			return &visibilityservice.CountChasmExecutionsResponse{Count: result.Count}, nil
		})
	require.ErrorIs(t, d.newActivities().ScanUnknownState(ctx), context.Canceled)
}
