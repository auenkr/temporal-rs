package reclaimresources

import (
	"encoding/json"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/worker/deletenamespace/deleteexecutions"
	"go.temporal.io/server/service/worker/deletenamespace/errors"
	"google.golang.org/protobuf/proto"
	"os"
	"path/filepath"
	"testing"
	"time"
)

var casesReclaim = []string{"empty", "populated", "delay", "remove", "blocked"}

func TestReclaimOracle(t *testing.T) {
	for _, name := range casesReclaim {
		t.Run(name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			var a *Activities
			var la *LocalActivities
			input := ReclaimResourcesParams{DeleteExecutionsParams: deleteexecutions.DeleteExecutionsParams{Namespace: "retired", NamespaceID: "fixture-id"}}
			if name == "delay" || name == "remove" {
				input.NamespaceDeleteDelay = 7 * time.Second
			}
			count := int64(0)
			if name != "empty" {
				count = 5
			}
			env.OnActivity(la.GetNamespaceCacheRefreshInterval, mock.Anything).Return(3*time.Second, nil).Once()
			env.OnActivity(la.CountExecutionsAdvVisibilityActivity, mock.Anything, namespace.ID("fixture-id"), namespace.Name("retired")).Return(count, nil).Once()
			var child any
			if count > 0 {
				expected := input.DeleteExecutionsParams
				expected.Config.ApplyDefaults()
				expected.TotalExecutionsCount = int(count)
				child = expected
				env.RegisterWorkflowWithOptions(deleteexecutions.DeleteExecutionsWorkflow, workflow.RegisterOptions{Name: deleteexecutions.WorkflowName})
				env.OnWorkflow(deleteexecutions.WorkflowName, mock.Anything, expected).Return(deleteexecutions.DeleteExecutionsResult{SuccessCount: 4, ErrorCount: 1}, nil).Once()
				var failure error
				if name == "blocked" {
					failure = errors.NewNoProgress(1)
				}
				env.OnActivity(a.EnsureNoExecutionsAdvVisibilityActivity, mock.Anything, namespace.ID("fixture-id"), namespace.Name("retired"), 1).Return(failure).Once()
			}
			if name != "blocked" {
				env.OnActivity(la.DeleteNamespaceActivity, mock.Anything, namespace.ID("fixture-id"), namespace.Name("retired")).Return(nil).Once()
			}
			reply := ""
			if name == "remove" {
				env.SetOnTimerScheduledListener(func(_ string, delay time.Duration) {
					if delay == 7*time.Second {
						env.UpdateWorkflow("update_namespace_delete_delay", "clear", &testsuite.TestUpdateCallback{
							OnReject: func(err error) { t.Error(err) }, OnAccept: func() {}, OnComplete: func(r any, err error) { require.NoError(t, err); reply = r.(string) },
						}, "0")
					}
				})
			}
			start := env.Now()
			env.ExecuteWorkflow(ReclaimResourcesWorkflow, input)
			env.AssertExpectations(t)
			var result ReclaimResourcesResult
			if name == "blocked" {
				var app *temporal.ApplicationError
				require.ErrorAs(t, env.GetWorkflowError(), &app)
				require.False(t, app.NonRetryable())
				require.Equal(t, "NoProgress", app.Type())
				var remaining int
				require.NoError(t, app.Details(&remaining))
				require.Equal(t, 1, remaining)
				reply = app.Message()
			} else {
				require.NoError(t, env.GetWorkflowError())
				require.NoError(t, env.GetWorkflowResult(&result))
				require.True(t, result.NamespaceDeleted)
				delay := input.NamespaceDeleteDelay
				if name == "remove" {
					delay = 0
					require.Equal(t, "Existing namespace delete delay timer is cancelled. Namespace delete delay is removed.", reply)
				}
				require.WithinDuration(t, start.Add(5*time.Second+delay), env.Now(), time.Second)
			}
			data, err := json.Marshal(map[string]any{"reply": reply, "child": child, "result": result, "input": input})
			require.NoError(t, err)
			t.Log(string(data))
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RECLAIM_DIR"), name+".json"), data, 0600))
		})
	}
}

func TestReclaimReplay(t *testing.T) {
	for _, name := range casesReclaim {
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join(os.Getenv("RECLAIM_DIR"), name+".pb"))
			require.NoError(t, err)
			var history historypb.History
			require.NoError(t, proto.Unmarshal(data, &history))
			r := worker.NewWorkflowReplayer()
			r.RegisterWorkflowWithOptions(ReclaimResourcesWorkflow, workflow.RegisterOptions{Name: WorkflowName})
			r.RegisterWorkflowWithOptions(deleteexecutions.DeleteExecutionsWorkflow, workflow.RegisterOptions{Name: deleteexecutions.WorkflowName})
			require.NoError(t, r.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), &history))
		})
	}
}
