package reclaimresources

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
)

type evalCounts struct {
	manager.VisibilityManager
	calls [][]string
	count int64
	err   error
}

func (c *evalCounts) CountWorkflowExecutions(_ context.Context, r *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
	c.calls = append(c.calls, []string{string(r.NamespaceID), string(r.Namespace), r.Query})
	if c.err != nil {
		return nil, c.err
	}
	return &manager.CountWorkflowExecutionsResponse{Count: c.count}, nil
}

func TestReclaimVisibilityRegistry(t *testing.T) {
	const name = namespace.Name("evals-reclaim-test")
	const id = namespace.ID("fixture-id")
	const advanced = "IsAdvancedVisibilityActivity"
	const count = "CountExecutionsAdvVisibilityActivity"
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	reader := &evalCounts{calls: [][]string{}}
	env.RegisterActivity(NewLocalActivities(reader, nil, nil, log.NewNoopLogger()))
	result, err := env.ExecuteActivity(advanced, name)
	require.NoError(t, err)
	var enabled bool
	require.NoError(t, result.Get(&enabled))
	require.True(t, enabled)
	require.Empty(t, reader.calls)
	rows := [][]any{{advanced, reader.calls, "true", "", false, ""}}
	for _, tc := range []struct {
		n   int64
		err error
	}{
		{0, nil}, {17, nil}, {math.MaxInt64, nil}, {0, serviceerror.NewUnavailable("offline")}, {0, serviceerror.NewNotFound("missing")}} {
		reader.calls, reader.count, reader.err = [][]string{}, tc.n, tc.err
		result, err := env.ExecuteActivity(count, id, name)
		require.Len(t, reader.calls, 1)
		if tc.err != nil {
			var app *temporal.ApplicationError
			require.ErrorAs(t, err, &app)
			rows = append(rows, []any{count, reader.calls, "", app.Type(), app.NonRetryable(), app.Message()})
		} else {
			require.NoError(t, err)
			var n int64
			require.NoError(t, result.Get(&n))
			require.Equal(t, tc.n, n)
			rows = append(rows, []any{count, reader.calls, strconv.FormatInt(n, 10), "", false, ""})
		}
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("VIS_RESULTS"), "go.json"), data, 0600))
}
