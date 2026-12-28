package scanner

import (
    "context"
    "os"
    "path/filepath"
    "testing"
    "time"

    "github.com/stretchr/testify/require"
    historypb "go.temporal.io/api/history/v1"
    "go.temporal.io/sdk/activity"
    "go.temporal.io/sdk/temporal"
    "go.temporal.io/sdk/testsuite"
    "go.temporal.io/sdk/worker"
    "go.temporal.io/sdk/workflow"
    "go.temporal.io/server/common/log"
    "google.golang.org/protobuf/proto"
)

func TestExecutionsOffline(t *testing.T) {
    for _, name := range []string{"success","failure"} {
        t.Run(name,func(t *testing.T){
            var suite testsuite.WorkflowTestSuite
            env := suite.NewTestWorkflowEnvironment()
            calls := 0
            env.RegisterActivityWithOptions(func(context.Context) error {
                calls++
                if name=="failure" {return temporal.NewNonRetryableApplicationError("mock failure","Mock",nil)}
                return nil
            },activity.RegisterOptions{Name:executionsScavengerActivityName})
            env.ExecuteWorkflow(ExecutionsScannerWorkflow)
            require.True(t,env.IsWorkflowCompleted())
            require.Equal(t,1,calls)
            if name=="failure" {require.ErrorContains(t,env.GetWorkflowError(),"mock failure")} else {require.NoError(t,env.GetWorkflowError())}
            data,err:=os.ReadFile(filepath.Join(os.Getenv("SCANNER_DIR"),name+".pb"))
            require.NoError(t,err)
            var h historypb.History
            require.NoError(t,proto.Unmarshal(data,&h))
            require.Len(t,h.Events,11)
            a:=h.Events[4].GetActivityTaskScheduledEventAttributes()
            require.Equal(t,executionsScavengerActivityName,a.GetActivityType().GetName())
            require.Equal(t,executionsScannerTaskQueueName,a.GetTaskQueue().GetName())
            require.Empty(t,a.GetInput().GetPayloads())
            require.Equal(t,activityOptions.ScheduleToStartTimeout,a.ScheduleToStartTimeout.AsDuration())
            require.Equal(t,activityOptions.StartToCloseTimeout,a.StartToCloseTimeout.AsDuration())
            require.Equal(t,activityOptions.HeartbeatTimeout,a.HeartbeatTimeout.AsDuration())
            require.Equal(t,time.Duration(0),a.ScheduleToCloseTimeout.AsDuration())
            require.Equal(t,activityRetryPolicy.InitialInterval,a.RetryPolicy.InitialInterval.AsDuration())
            require.Equal(t,activityRetryPolicy.MaximumInterval,a.RetryPolicy.MaximumInterval.AsDuration())
            require.Equal(t,activityRetryPolicy.BackoffCoefficient,a.RetryPolicy.BackoffCoefficient)
            require.Equal(t,activityRetryPolicy.MaximumAttempts,a.RetryPolicy.MaximumAttempts)
            r:=worker.NewWorkflowReplayer()
            r.RegisterWorkflowWithOptions(ExecutionsScannerWorkflow,workflow.RegisterOptions{Name:executionsScannerWFTypeName})
            require.NoError(t,r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()),&h))
        })
    }
}
