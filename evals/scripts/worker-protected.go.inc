package deletenamespace

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/server/common/namespace"
)

func TestProtectedRegistry(t *testing.T) {
	const activity = "ValidateProtectedNamespacesActivity"
	data, err := os.ReadFile(os.Getenv("PROTECTED_CASES"))
	require.NoError(t, err)
	var cases [][2]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &cases))
	require.Len(t, cases, 12)
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	var current []string
	reads := 0
	component := &deleteNamespaceComponent{protectedNamespaces: func() []string {
		reads++
		return current
	}}
	// Use the same activity object and default SDK method names as RegisterWorkflow.
	env.RegisterActivity(component.deleteNamespaceLocalActivities())
	var rows [][]any
	for i, pair := range cases {
		var name namespace.Name
		require.NoError(t, json.Unmarshal(pair[0], &name))
		require.NoError(t, json.Unmarshal(pair[1], &current))
		_, err := env.ExecuteActivity(activity, name)
		require.Equal(t, i+1, reads)
		row := []any{activity, name, "", false, ""}
		if err != nil {
			var app *temporal.ApplicationError
			require.True(t, errors.As(err, &app), "%v", err)
			require.Equal(t, "FailedPrecondition", app.Type())
			require.True(t, app.NonRetryable())
			row = []any{activity, name, app.Type(), app.NonRetryable(), app.Message()}
		}
		rows = append(rows, row)
	}
	raw, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "go.json"), raw, 0600))
}
