package deleteexecutions

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"os"
	"path/filepath"
	"testing"
)

type evalPages struct {
	manager.VisibilityManager
	calls [][]any
	next  []byte
	err   error
}

func (p *evalPages) ListWorkflowExecutions(_ context.Context, r *manager.ListWorkflowExecutionsRequestV2) (*manager.ListWorkflowExecutionsResponse, error) {
	p.calls = append(p.calls, []any{r.NamespaceID, r.Namespace, r.Query, r.PageSize, r.NextPageToken})
	if p.err != nil {
		return nil, p.err
	}
	return &manager.ListWorkflowExecutionsResponse{NextPageToken: p.next}, nil
}
func TestReclaimPagesRegistry(t *testing.T) {
	const name = "GetNextPageTokenActivity"
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestActivityEnvironment()
	reader := &evalPages{}
	env.RegisterActivity(NewLocalActivities(reader, metrics.NoopMetricsHandler, log.NewNoopLogger()))
	var rows [][]any
	for _, tc := range []struct {
		size          int
		input, output []byte
		err           error
	}{
		{1, nil, []byte{0, 255, 128}, nil}, {2, []byte{0, 255, 128}, []byte{1, 0}, nil},
		{3, []byte{1, 0}, nil, nil}, {1000, []byte{}, []byte{}, nil},
		{7, nil, nil, serviceerror.NewUnavailable("offline")}, {9, []byte{255}, nil, serviceerror.NewNotFound("missing")},
	} {
		reader.calls, reader.next, reader.err = nil, tc.output, tc.err
		result, err := env.ExecuteActivity(name, GetNextPageTokenParams{Namespace: "evals-reclaim-test", NamespaceID: "fixture-id", PageSize: tc.size, NextPageToken: tc.input})
		require.Len(t, reader.calls, 1)
		if tc.err != nil {
			var app *temporal.ApplicationError
			require.ErrorAs(t, err, &app)
			rows = append(rows, []any{name, reader.calls, "", app.Type(), app.NonRetryable(), app.Message()})
		} else {
			require.NoError(t, err)
			var token []byte
			require.NoError(t, result.Get(&token))
			require.Equal(t, hex.EncodeToString(tc.output), hex.EncodeToString(token))
			rows = append(rows, []any{name, reader.calls, hex.EncodeToString(token), "", false, ""})
		}
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("PAGE_RESULTS"), "go.json"), data, 0600))
}
