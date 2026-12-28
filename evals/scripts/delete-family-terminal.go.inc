package deletenamespace

import (
    "encoding/json"
    "os"
    "testing"
    "time"

    "github.com/stretchr/testify/mock"
    "github.com/stretchr/testify/require"
    "go.temporal.io/sdk/testsuite"
    "go.temporal.io/sdk/temporal"
    "go.temporal.io/server/common/namespace"
    de "go.temporal.io/server/service/worker/deletenamespace/deleteexecutions"
    rr "go.temporal.io/server/service/worker/deletenamespace/reclaimresources"
)

// The SDK test environments have no service connections. Each child runs separately
// with the input from the Rust command. Its Go result feeds the enclosing Go mock.
func TestFamilyTerminal(t *testing.T) {
    require.Equal(t,"true",os.Getenv("GITHUB_ACTIONS"))
    data,err:=os.ReadFile(os.Getenv("FAMILY_TERMINAL"))
    require.NoError(t,err)
    var traces []struct{
        Parent DeleteNamespaceWorkflowResult
        ReclaimInput rr.ReclaimResourcesParams
        ExecutionsInput de.DeleteExecutionsParams
        Page de.DeleteExecutionsActivityParams
        PageResult de.DeleteExecutionsActivityResult
        Child de.DeleteExecutionsResult
        Ensure []any
        Reclaim rr.ReclaimResourcesResult
        Failure []any
    }
    require.NoError(t,json.Unmarshal(data,&traces))
    require.Len(t,traces,3)
    const id namespace.ID="abcde123"
    const name namespace.Name="fixture-deleted-abcde"
    for index,trace:=range traces {
        errors:=min(index,1)
        require.Equal(t,id,trace.ExecutionsInput.NamespaceID)
        require.Equal(t,name,trace.ExecutionsInput.Namespace)
        require.Equal(t,id,trace.ReclaimInput.NamespaceID)
        require.Equal(t,name,trace.ReclaimInput.Namespace)
        require.Equal(t,de.DeleteExecutionsActivityResult{SuccessCount:5-errors,ErrorCount:errors},trace.PageResult)
        var suite testsuite.WorkflowTestSuite
        execution:=suite.NewTestWorkflowEnvironment()
        var pages *de.Activities
        var cursor *de.LocalActivities
        execution.OnActivity(cursor.GetNextPageTokenActivity,mock.Anything,de.GetNextPageTokenParams{Namespace:name,NamespaceID:id,PageSize:1000}).Return(nil,nil).Once()
        execution.OnActivity(pages.DeleteExecutionsActivity,mock.Anything,trace.Page).Return(trace.PageResult,nil).Once()
        execution.ExecuteWorkflow(de.DeleteExecutionsWorkflow,trace.ExecutionsInput)
        require.NoError(t,execution.GetWorkflowError())
        var counts de.DeleteExecutionsResult
        require.NoError(t,execution.GetWorkflowResult(&counts))
        require.Equal(t,trace.Child,counts)
        execution.AssertExpectations(t)

        reclaim:=suite.NewTestWorkflowEnvironment()
        var visibility *rr.Activities
        var local *rr.LocalActivities
        reclaim.RegisterWorkflow(de.DeleteExecutionsWorkflow)
        reclaim.OnWorkflow(de.DeleteExecutionsWorkflow,mock.Anything,trace.ExecutionsInput).Return(counts,nil).Once()
        reclaim.OnActivity(local.GetNamespaceCacheRefreshInterval,mock.Anything).Return(3*time.Second,nil).Once()
        reclaim.OnActivity(local.CountExecutionsAdvVisibilityActivity,mock.Anything,id,name).Return(int64(5),nil).Once()
        require.Equal(t,[]any{string(id),string(name),float64(counts.ErrorCount)},trace.Ensure)
        var visibilityError error
        if index==2 {
            visibilityError=temporal.NewNonRetryableApplicationError("blocked","NoProgress",nil,counts.ErrorCount)
        } else {
            reclaim.OnActivity(local.DeleteNamespaceActivity,mock.Anything,id,name).Return(nil).Once()
        }
        reclaim.OnActivity(visibility.EnsureNoExecutionsAdvVisibilityActivity,mock.Anything,id,name,counts.ErrorCount).Return(visibilityError).Once()
        reclaim.ExecuteWorkflow(rr.ReclaimResourcesWorkflow,trace.ReclaimInput)
        var outcome rr.ReclaimResourcesResult
        if index==2 {
            var app *temporal.ApplicationError
            require.ErrorAs(t,reclaim.GetWorkflowError(),&app)
            var remaining int
            require.NoError(t,app.Details(&remaining))
            require.Equal(t,trace.Failure,[]any{app.Type(),app.Message(),app.NonRetryable(),float64(remaining)})
            t.Logf("matched blocked reclamation %v",trace.Failure)
        } else {
            require.NoError(t,reclaim.GetWorkflowError())
            require.NoError(t,reclaim.GetWorkflowResult(&outcome))
            require.Equal(t,trace.Reclaim,outcome)
        }
        reclaim.AssertExpectations(t)

        parent:=suite.NewTestWorkflowEnvironment()
        var a *localActivities
        const source namespace.Name="fixture"
        parent.OnActivity(a.GetNamespaceInfoActivity,mock.Anything,namespace.EmptyID,source).Return(getNamespaceInfoResult{NamespaceID:id,Namespace:source,CurrentCluster:"west",ActiveCluster:"west",Clusters:[]string{"west"},CanDeleteFromCurrentCluster:true},nil).Once()
        parent.OnActivity(a.ValidateProtectedNamespacesActivity,mock.Anything,source).Return(nil).Once()
        parent.OnActivity(a.ValidateNexusEndpointsActivity,mock.Anything,id,source).Return(nil).Once()
        parent.OnActivity(a.MarkNamespaceDeletedActivity,mock.Anything,source).Return(nil).Once()
        parent.OnActivity(a.GenerateDeletedNamespaceNameActivity,mock.Anything,id,source).Return(name,nil).Once()
        parent.OnActivity(a.RenameNamespaceActivity,mock.Anything,id,source,name).Return(nil).Once()
        parent.RegisterWorkflow(rr.ReclaimResourcesWorkflow)
        // The parent only waits for start. Its child outcome is tested independently above.
        parent.OnWorkflow(rr.ReclaimResourcesWorkflow,mock.Anything,trace.ReclaimInput).Return(outcome,nil).Once()
        parent.ExecuteWorkflow(DeleteNamespaceWorkflow,DeleteNamespaceWorkflowParams{Namespace:source})
        require.NoError(t,parent.GetWorkflowError())
        var result DeleteNamespaceWorkflowResult
        require.NoError(t,parent.GetWorkflowResult(&result))
        require.Equal(t,trace.Parent,result)
        parent.AssertExpectations(t)
        t.Logf("matched mock terminal results parent=%+v execution=%+v reclaim=%+v",result,counts,outcome)
    }
}
