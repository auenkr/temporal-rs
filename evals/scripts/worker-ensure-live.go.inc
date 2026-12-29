package reclaimresources

import (
	"context"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/primitives"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestEnsureLiveWorker(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "temporal_ensure_eval", os.Getenv("DBNAME"))
	require.Equal(t, "temporal_visibility_ensure_eval", os.Getenv("VISIBILITY_DBNAME"))
	const ns = "evals-reclaim-full"
	cli, err := client.Dial(client.Options{HostPort: "127.0.0.1:7233", Namespace: ns, Identity: "ensure-go"})
	require.NoError(t, err)
	defer cli.Close()
	desc, err := cli.WorkflowService().DescribeNamespace(t.Context(), &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, err)
	require.NoError(t, uuid.Validate(os.Getenv("ENSURE_NS_ID")))
	require.NoError(t, uuid.Validate(os.Getenv("ENSURE_NONCE")))
	require.Equal(t, ns, desc.NamespaceInfo.Name)
	require.Equal(t, os.Getenv("ENSURE_NS_ID"), desc.NamespaceInfo.Id)
	require.Equal(t, os.Getenv("ENSURE_NONCE"), desc.NamespaceInfo.Description)
	stop := filepath.Join(os.Getenv("RESULTS"), "stop-live-go")
	require.NoFileExists(t, stop)
	r := &observedSQL{VisibilityManager: ensureManager(t)}
	w := worker.New(cli, primitives.DeleteNamespaceActivityTQ, worker.Options{DisableWorkflowWorker: true, BackgroundActivityContext: headers.SetCallerType(context.Background(), headers.CallerTypePreemptable)})
	w.RegisterActivity(NewActivities(r, log.NewNoopLogger()).EnsureNoExecutionsAdvVisibilityActivity)
	require.NoError(t, w.Start())
	require.Eventually(t, func() bool { _, err := os.Stat(stop); return err == nil }, 100*time.Second, 100*time.Millisecond)
	w.Stop()
	require.Len(t, r.calls, 8)
	for _, row := range r.calls {
		require.Equal(t, int64(6), row[5])
	}
}
