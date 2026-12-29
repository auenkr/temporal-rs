package deletenamespace

import (
    "encoding/json"
    "math"
    "os"
    "path/filepath"
    "strconv"
    "testing"
    "time"

    "github.com/stretchr/testify/require"
    "go.temporal.io/sdk/testsuite"
    "go.temporal.io/server/common/dynamicconfig"
    "go.temporal.io/server/common/log"
)

func TestCacheIntervalRegistry(t *testing.T) {
    const name = "GetNamespaceCacheRefreshInterval"
    client := dynamicconfig.NewMemoryClient()
    logger := log.NewNoopLogger()
    config := dynamicconfig.NewCollection(client, logger)
    component := &deleteNamespaceComponent{
        namespaceCacheRefreshInterval: dynamicconfig.NamespaceCacheRefreshInterval.Get(config),
        logger: logger,
    }
    var suite testsuite.WorkflowTestSuite
    env := suite.NewTestActivityEnvironment()
    env.RegisterActivity(component.reclaimResourcesLocalActivities())
    var rows [][2]string
    read := func(want time.Duration) {
        result, err := env.ExecuteActivity(name)
        require.NoError(t, err)
        var got time.Duration
        require.NoError(t, result.Get(&got))
        require.Equal(t, want, got)
        rows = append(rows, [2]string{name, strconv.FormatInt(int64(got),10)})
    }
    read(2*time.Second)
    for _, d := range []time.Duration{1, 0, -17, 3123456789, math.MaxInt64, math.MinInt64} {
        undo := client.OverrideSetting(dynamicconfig.NamespaceCacheRefreshInterval, d)
        read(d)
        undo()
    }
    read(2*time.Second)
    data, err := json.Marshal(rows)
    require.NoError(t, err)
    require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("INTERVAL_RESULTS"),"go.json"), data, 0600))
}
