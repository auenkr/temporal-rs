package reclaimresources

import (
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
 "time"
 "github.com/stretchr/testify/mock"
 "github.com/stretchr/testify/require"
 historypb "go.temporal.io/api/history/v1"
 "go.temporal.io/sdk/testsuite"
 "go.temporal.io/sdk/worker"
 "go.temporal.io/sdk/workflow"
 "go.temporal.io/server/common/log"
 "go.temporal.io/server/common/namespace"
 "go.temporal.io/server/service/worker/deletenamespace/deleteexecutions"
 "google.golang.org/protobuf/proto"
)

var casesReclaim=[]string{"empty","populated","delay"}
func TestReclaimOracle(t *testing.T) {
 for _,name:=range casesReclaim { t.Run(name,func(t *testing.T){
 var suite testsuite.WorkflowTestSuite
 env:=suite.NewTestWorkflowEnvironment()
 var a *Activities
 var la *LocalActivities
 input:=ReclaimResourcesParams{DeleteExecutionsParams:deleteexecutions.DeleteExecutionsParams{Namespace:"retired",NamespaceID:"fixture-id"}}
 if name=="delay" {input.NamespaceDeleteDelay=7*time.Second}
 count:=int64(0)
 if name!="empty" {count=5}
 env.OnActivity(la.GetNamespaceCacheRefreshInterval,mock.Anything).Return(3*time.Second,nil).Once()
 env.OnActivity(la.CountExecutionsAdvVisibilityActivity,mock.Anything,namespace.ID("fixture-id"),namespace.Name("retired")).Return(count,nil).Once()
 var child any
 if count>0 {
 expected:=input.DeleteExecutionsParams
 expected.Config.ApplyDefaults()
 expected.TotalExecutionsCount=int(count)
 child=expected
 env.RegisterWorkflowWithOptions(deleteexecutions.DeleteExecutionsWorkflow, workflow.RegisterOptions{Name:deleteexecutions.WorkflowName})
 env.OnWorkflow(deleteexecutions.WorkflowName,mock.Anything,expected).Return(deleteexecutions.DeleteExecutionsResult{SuccessCount:4,ErrorCount:1},nil).Once()
 env.OnActivity(a.EnsureNoExecutionsAdvVisibilityActivity,mock.Anything,namespace.ID("fixture-id"),namespace.Name("retired"),1).Return(nil).Once()
 }
 env.OnActivity(la.DeleteNamespaceActivity,mock.Anything,namespace.ID("fixture-id"),namespace.Name("retired")).Return(nil).Once()
 start:=env.Now()
 env.ExecuteWorkflow(ReclaimResourcesWorkflow,input)
 require.NoError(t,env.GetWorkflowError())
 env.AssertExpectations(t)
 var result ReclaimResourcesResult
 require.NoError(t,env.GetWorkflowResult(&result))
 require.True(t,result.NamespaceDeleted)
 require.WithinDuration(t,start.Add(5*time.Second+input.NamespaceDeleteDelay),env.Now(),time.Second)
 data,err:=json.Marshal(map[string]any{"child":child,"result":result,"input":input})
 require.NoError(t,err)
 t.Log(string(data))
 require.NoError(t,os.WriteFile(filepath.Join(os.Getenv("RECLAIM_DIR"),name+".json"),data,0600))
 }) }
}

func TestReclaimReplay(t *testing.T) {
 for _,name:=range casesReclaim { t.Run(name,func(t *testing.T){
 data,err:=os.ReadFile(filepath.Join(os.Getenv("RECLAIM_DIR"),name+".pb"))
 require.NoError(t,err)
 var history historypb.History
 require.NoError(t,proto.Unmarshal(data,&history))
 r:=worker.NewWorkflowReplayer()
 r.RegisterWorkflowWithOptions(ReclaimResourcesWorkflow,workflow.RegisterOptions{Name:WorkflowName})
 r.RegisterWorkflowWithOptions(deleteexecutions.DeleteExecutionsWorkflow,workflow.RegisterOptions{Name:deleteexecutions.WorkflowName})
 require.NoError(t,r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()),&history))
 }) }
}
