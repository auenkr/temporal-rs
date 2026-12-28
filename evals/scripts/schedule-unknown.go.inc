package scheduleinvariants

import (
    "context"
    "os"
    "testing"
    "fmt"
    "github.com/stretchr/testify/require"
    "go.temporal.io/server/common/namespace"
    "go.temporal.io/server/api/visibilityservice/v1"
    "go.uber.org/mock/gomock"
)

func TestUnknownOracle(t *testing.T){
    d:=newTestDeps(t)
    ctx,cancel:=context.WithCancel(context.Background())
    defer cancel()
    const name="evals-schedule-unknown"
    const id="11111111-1111-4111-8111-111111111111"
    d.namespaceRegistry.EXPECT().GetAllNamespaces().Return([]*namespace.Namespace{
        deletedNS("d","deleted",testClusterName), softDeletedNS("s","soft",testClusterName),
        globalNS("p","passive","other-cluster"),globalNS(id,name,testClusterName),
    })
    d.namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(name)).Return(namespace.ID(id),nil)
    d.visibilityManager.EXPECT().CountChasmExecutions(gomock.Any(),gomock.Any()).DoAndReturn(
        func(_ context.Context,r *visibilityservice.CountChasmExecutionsRequest)(*visibilityservice.CountChasmExecutionsResponse,error){
            defer cancel()
            require.Equal(t,name,r.Namespace)
            require.Equal(t,id,r.NamespaceId)
            require.NoError(t,os.WriteFile(os.Getenv("SCAN_ORACLE"),[]byte(fmt.Sprintf("%d\n%s\n%s\n%s\n2",r.ArchetypeId,r.Namespace,r.NamespaceId,r.Query)),0600))
            return &visibilityservice.CountChasmExecutionsResponse{Count:2},nil
        })
    require.ErrorIs(t,d.newActivities().ScanUnknownState(ctx),context.Canceled)
}
