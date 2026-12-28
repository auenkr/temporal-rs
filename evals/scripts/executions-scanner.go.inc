package scanner

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/stretchr/testify/mock"
	b "go.temporal.io/server/service/worker/scanner/build_ids"
	si "go.temporal.io/server/service/worker/scanner/scheduleinvariants"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
    "go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"google.golang.org/protobuf/proto"
)

func TestExecutionsOffline(t *testing.T) {
	// Method values are registration keys only. No activity receiver is constructed.
	var scans *si.Activities
	for _, tc := range []struct {
		wf, act, queue string
		fn, method     any
		custom         bool
	}{
		{executionsScannerWFTypeName, executionsScavengerActivityName, executionsScannerTaskQueueName, ExecutionsScannerWorkflow, nil, false},
		{b.BuildIdScavangerWorkflowName, b.BuildIdScavangerActivityName, b.BuildIdScavengerTaskQueueName, b.BuildIdScavangerWorkflow, nil, false},
		{b.BuildIdScavangerWorkflowName, b.BuildIdScavangerActivityName, b.BuildIdScavengerTaskQueueName, b.BuildIdScavangerWorkflow, nil, true},
		{si.OverdueNextActionTimeWorkflowName, si.OverdueNextActionTimeActivityName, si.OverdueNextActionTimeTaskQueue, si.OverdueNextActionTimeWorkflow, scans.ScanOverdueNextActionTime, false},
		{si.StuckOpenWorkflowName, si.StuckOpenActivityName, si.StuckOpenTaskQueue, si.StuckOpenWorkflow, scans.ScanStuckOpen, false},
		{si.UnknownStateWorkflowName, si.UnknownStateActivityName, si.UnknownStateTaskQueue, si.UnknownStateWorkflow, scans.ScanUnknownState, false},
	} {
		for _, outcome := range []string{"success", "failure"} {
			name := fmt.Sprintf("%s-%t-%s", tc.wf, tc.custom, outcome)
			t.Run(name, func(t *testing.T) {
				var suite testsuite.WorkflowTestSuite
				env := suite.NewTestWorkflowEnvironment()
				env.RegisterWorkflowWithOptions(tc.fn, workflow.RegisterOptions{Name: tc.wf})
				var failure error
				if outcome == "failure" {
					failure = temporal.NewNonRetryableApplicationError("mock failure", "Mock", nil)
				}
				var args []any
				var input b.BuildIdScavangerInput
				build := tc.wf == b.BuildIdScavangerWorkflowName
				if build {
					if tc.custom {
						input = b.BuildIdScavangerInput{NamespaceListPageSize: 7, TaskQueueListPageSize: 13, IgnoreRetentionTime: true}
					}
					args = []any{input}
					env.RegisterActivityWithOptions(func(context.Context, b.BuildIdScavangerInput) error { panic("unexpected activity") }, activity.RegisterOptions{Name: tc.act})
					env.OnActivity(tc.act, mock.Anything, input).Return(failure).Once()
				} else {
					method := tc.method
					if method == nil {
						method = func(context.Context) error { panic("unexpected activity") }
					}
					env.RegisterActivityWithOptions(method, activity.RegisterOptions{Name: tc.act})
					env.OnActivity(tc.act, mock.Anything).Return(failure).Once()
				}
				env.ExecuteWorkflow(tc.wf, args...)
				require.True(t, env.IsWorkflowCompleted())
				env.AssertExpectations(t)
				if tc.method != nil {
					var next *workflow.ContinueAsNewError
					require.ErrorAs(t, env.GetWorkflowError(), &next)
					require.Equal(t, tc.wf, next.WorkflowType.Name)
				} else if failure != nil {
					require.ErrorContains(t, env.GetWorkflowError(), "mock failure")
				} else {
					require.NoError(t, env.GetWorkflowError())
				}
				data, err := os.ReadFile(filepath.Join(os.Getenv("SCANNER_DIR"), name+".pb"))
				require.NoError(t, err)
				var h historypb.History
				require.NoError(t, proto.Unmarshal(data, &h))
				require.Len(t, h.Events, 11)
				a := h.Events[4].GetActivityTaskScheduledEventAttributes()
				require.Equal(t, tc.act, a.GetActivityType().GetName())
				require.Equal(t, tc.queue, a.GetTaskQueue().GetName())
				require.Zero(t, a.ScheduleToCloseTimeout.AsDuration())
				if build {
					require.Len(t, a.GetInput().GetPayloads(), 1)
					raw, _ := json.Marshal(input)
					require.JSONEq(t, string(raw), string(a.Input.Payloads[0].Data))
					require.Nil(t, a.RetryPolicy)
					require.Zero(t, a.ScheduleToStartTimeout.AsDuration())
					require.Equal(t, 6*time.Hour, a.StartToCloseTimeout.AsDuration())
					require.Equal(t, 30*time.Second, a.HeartbeatTimeout.AsDuration())
				} else {
					require.Empty(t, a.GetInput().GetPayloads())
					opts := activityOptions
					if tc.method != nil {
						opts = workflow.ActivityOptions{StartToCloseTimeout: 365 * 24 * time.Hour, HeartbeatTimeout: 30 * time.Second, RetryPolicy: &temporal.RetryPolicy{InitialInterval: 5 * time.Minute, BackoffCoefficient: 1, MaximumAttempts: 10}}
						next := h.Events[10].GetWorkflowExecutionContinuedAsNewEventAttributes()
						require.Equal(t, tc.wf, next.GetWorkflowType().GetName())
						require.Equal(t, tc.queue, next.GetTaskQueue().GetName())
					}
					require.Equal(t, opts.ScheduleToStartTimeout, a.ScheduleToStartTimeout.AsDuration())
					require.Equal(t, opts.StartToCloseTimeout, a.StartToCloseTimeout.AsDuration())
					require.Equal(t, opts.HeartbeatTimeout, a.HeartbeatTimeout.AsDuration())
					require.Equal(t, opts.RetryPolicy.InitialInterval, a.RetryPolicy.InitialInterval.AsDuration())
					require.Equal(t, opts.RetryPolicy.MaximumInterval, a.RetryPolicy.MaximumInterval.AsDuration())
					require.Equal(t, opts.RetryPolicy.BackoffCoefficient, a.RetryPolicy.BackoffCoefficient)
					require.Equal(t, opts.RetryPolicy.MaximumAttempts, a.RetryPolicy.MaximumAttempts)
				}
				r, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{Interceptors: []interceptor.WorkerInterceptor{&scannerAliases{}}})
                require.NoError(t,err)
				r.RegisterWorkflowWithOptions(tc.fn, workflow.RegisterOptions{Name: tc.wf})
				require.NoError(t, r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), &h))
			})
		}
	}
}

// The SDK replayer exposes no RegisterActivityWithOptions. Restore only the
// three method aliases from scanner.go. Leave unknown commands untouched.
type scannerAliases struct { interceptor.WorkerInterceptorBase }
type aliasInbound struct { interceptor.WorkflowInboundInterceptorBase }
type aliasOutbound struct { interceptor.WorkflowOutboundInterceptorBase }

func (*scannerAliases) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
    return &aliasInbound{interceptor.WorkflowInboundInterceptorBase{Next:next}}
}
func (i *aliasInbound) Init(next interceptor.WorkflowOutboundInterceptor) error {
    return i.Next.Init(&aliasOutbound{interceptor.WorkflowOutboundInterceptorBase{Next:next}})
}
func (o *aliasOutbound) ExecuteActivity(ctx workflow.Context, name string, args ...any) workflow.Future {
    switch name {
    case "ScanOverdueNextActionTime":
        name=si.OverdueNextActionTimeActivityName
    case "ScanStuckOpen":
        name=si.StuckOpenActivityName
    case "ScanUnknownState":
        name=si.UnknownStateActivityName
    }
    return o.Next.ExecuteActivity(ctx,name,args...)
}
