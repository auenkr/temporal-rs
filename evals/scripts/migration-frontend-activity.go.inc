package migration

import (
    "encoding/json"
    "os"
    "path/filepath"
    "testing"
    "time"

    "github.com/stretchr/testify/require"
    wf "go.temporal.io/api/workflowservice/v1"
    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials/insecure"
)

// One activity invocation per process. The only downstream is a file in
// this run's private directory. No worker or replication client is wired.
func TestCapturedMigrationList(t *testing.T) {
    require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
    require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
    require.Equal(t, "temporal_visibility_business_ids", os.Getenv("VISIBILITY_DBNAME"))
    dir := os.Getenv("LIST_CAPTURE_DIR")
    require.NotEmpty(t, dir)
    var input struct {
        Namespace, Query, Previous, Output string
        Size int32
    }
    require.NoError(t, json.NewDecoder(os.Stdin).Decode(&input))
    require.Regexp(t, `^evals-migration-[0-9a-f-]{36}$`, input.Namespace)
    require.Equal(t, "WorkflowType = 'MigrationSeed'", input.Query)
    require.Regexp(t, `^[a-z0-9-]+$`, input.Output)
    req := &wf.ListWorkflowExecutionsRequest{Namespace: input.Namespace, Query: input.Query, PageSize: input.Size}
    if input.Previous != "" {
        require.Regexp(t, `^[a-z0-9-]+$`, input.Previous)
        data, err := os.ReadFile(filepath.Join(dir, input.Previous+".json"))
        require.NoError(t, err)
        var previous listWorkflowsResponse
        require.NoError(t, json.Unmarshal(data, &previous))
        require.NotEmpty(t, previous.NextPageToken)
        req.NextPageToken = previous.NextPageToken
    }
    conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
    require.NoError(t, err)
    defer conn.Close()
    a := &activities{frontendClient: wf.NewWorkflowServiceClient(conn)}
    page, err := a.ListWorkflows(t.Context(), req)
    require.NoError(t, err)
    require.NoError(t, page.Error)
    if len(page.Executions) == 0 {
        require.Nil(t, page.NextPageToken)
        require.Equal(t, time.Time{}, page.LastStartTime)
        require.Equal(t, time.Time{}, page.LastCloseTime)
    }
    data, err := json.Marshal(page)
    require.NoError(t, err)
    path := filepath.Join(dir, input.Output+".json")
    require.NoError(t, os.WriteFile(path+".tmp", data, 0600))
    require.NoError(t, os.Rename(path+".tmp", path))
}
