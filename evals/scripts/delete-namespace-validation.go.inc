package deletenamespace

import (
    "context"
    "encoding/json"
    "os"
    "testing"

    "github.com/stretchr/testify/mock"
    "github.com/stretchr/testify/require"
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
            info := getNamespaceInfoResult{NamespaceID:"abcde123", Namespace:"test", CurrentCluster:"west", ActiveCluster:"west", Clusters:[]string{"west","east"}, CanDeleteFromCurrentCluster:true}
            switch scenario {
            case "system-name": info.Namespace = primitives.SystemLocalNamespace
            case "system-id": info.NamespaceID = primitives.SystemNamespaceID
            case "passive": info.ActiveCluster = "east"; info.CanDeleteFromCurrentCluster = false
            case "resolver-denies": info.CanDeleteFromCurrentCluster = false
            case "resolver-allows": info.ActiveCluster = "east"
            }
            ctrl := gomock.NewController(t)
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
                metadataManager:persistence.NewMockMetadataManager(ctrl),
                nexusEndpointManager:endpoints, logger:log.NewNoopLogger(),
                protectedNamespaces:func() []string { if scenario=="protected" { return []string{"test"} }; return nil },
                allowDeleteNamespaceIfNexusEndpointTarget:func() bool { return scenario=="bypass" },
                nexusEndpointListDefaultPageSize:func() int { return 1 },
            }
            env.OnActivity(a.GetNamespaceInfoActivity,mock.Anything,mock.Anything,mock.Anything).Return(func(_ context.Context,id namespace.ID,n namespace.Name)(getNamespaceInfoResult,error){
                record("info",string(id),string(n)); return info,nil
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
