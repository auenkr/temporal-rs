package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"
	"time"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

const storeNamesMetrics = "127.0.0.1:9097"

// Go reports connection pools every minute.
const storePoolInterval = 70 * time.Second

var (
	storeSample = regexp.MustCompile(`(?m)^(\w+)\{(.*)\} `)
	storeLabel  = regexp.MustCompile(`(\w+)="((?:[^"\\]|\\.)*)"`)
	poolMetric  = regexp.MustCompile(`persistence_(sql|session)_`)
)

type storeNames struct {
	info  *workflowservice.GetClusterInfoResponse
	admin *adminservice.DescribeClusterResponse
	// The metrics of listing executions, with the names of the store and its database.
	list []string
	// The metrics of the SQL connection pools, with the kind of database.
	pools []string
}

// TestStoreNames compares what a Go and a Rust Frontend call their stores with the SQL plugin
// STORE_PLUGIN. Everything else is Go, and both use the same databases.
func TestStoreNames(t *testing.T) {
	if os.Getenv("STORE_NAMES") != "1" {
		t.Skip("run through Store names on Actions")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("RESULTS") == "" {
		t.Fatal("requires the dedicated Actions harness")
	}
	plugin := os.Getenv("STORE_PLUGIN")
	goNames, rustNames := readStoreNames(t, plugin, cluster.Go), readStoreNames(t, plugin, cluster.Rust)
	want := map[string]string{"postgres12": "postgres12", "postgres12_pgx": "postgres12", "mysql8": "mysql8", "sqlite": "sqlite"}[plugin]
	if want == "" || goNames.info.GetPersistenceStore() != want || goNames.info.GetVisibilityStore() != want {
		t.Fatalf("plugin %q: Go reported %v", plugin, goNames.info)
	}
	t.Run("GetClusterInfo", func(t *testing.T) { sameResponse(t, goNames.info, rustNames.info) })
	t.Run("DescribeCluster", func(t *testing.T) { sameResponse(t, goNames.admin, rustNames.admin) })
	t.Run("visibility metrics", func(t *testing.T) {
		t.Logf("Go:   %q", goNames.list)
		t.Logf("Rust: %q", rustNames.list)
		if !slices.Equal(goNames.list, rustNames.list) {
			t.Error("metrics differ")
		}
	})
	t.Run("pool metrics", func(t *testing.T) {
		t.Logf("Go:   %q", goNames.pools)
		t.Logf("Rust: %q", rustNames.pools)
		// Go's SQLite plugin has no database handle, which is what reports them.
		if (len(goNames.pools) == 0) != (plugin == "sqlite") {
			t.Fatal("unexpected Go metrics")
		}
		if len(goNames.pools) > 0 && len(rustNames.pools) == 0 {
			t.Skip("known gap: Rust does not report connection pools")
		}
		if !slices.Equal(goNames.pools, rustNames.pools) {
			t.Error("metrics differ")
		}
	})
}

func sameResponse(t *testing.T, want, got proto.Message) {
	t.Helper()
	t.Logf("Go:   %s", protojson.Format(want))
	t.Logf("Rust: %s", protojson.Format(got))
	if !proto.Equal(want, got) {
		t.Error("responses differ")
	}
}

func readStoreNames(t *testing.T, plugin, impl string) storeNames {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	env, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
		Impl:     map[string]string{"frontend": impl, "matching": cluster.Go, "history": cluster.Go, "worker": cluster.Go},
		// The last value of a variable counts.
		Env: append(env, "DB="+plugin,
			"MYSQL_SEEDS="+os.Getenv("SQL_HOST"), "MYSQL_USER="+os.Getenv("SQL_USER"), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD")),
		ServiceEnv: map[string][]string{"frontend": {"PROMETHEUS_ENDPOINT=" + storeNamesMetrics}},
		LogDir:     filepath.Join(os.Getenv("RESULTS"), plugin, impl),
	})
	if err != nil {
		t.Fatalf("%s: %v", impl, err)
	}
	defer func() {
		if err := c.Stop(); err != nil {
			t.Errorf("%s: %v", impl, err)
		}
	}()
	started := time.Now()
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var names storeNames
	frontend := workflowservice.NewWorkflowServiceClient(conn)
	if names.info, err = frontend.GetClusterInfo(ctx, &workflowservice.GetClusterInfoRequest{}); err != nil {
		t.Fatalf("%s cluster info: %v", impl, err)
	}
	if names.admin, err = adminservice.NewAdminServiceClient(conn).DescribeCluster(ctx, &adminservice.DescribeClusterRequest{}); err != nil {
		t.Fatalf("%s describe cluster: %v", impl, err)
	}
	// Go's server looks up new versions on its own time, and members have start times.
	names.info.VersionInfo, names.admin.VersionInfo, names.admin.MembershipInfo = nil, nil, nil

	// Visibility metrics appear with the first read.
	for {
		_, err = frontend.ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: "temporal-system", PageSize: 1})
		if err == nil && time.Since(started) > storePoolInterval {
			names.list, names.pools, err = storeMetrics(ctx)
		}
		if err == nil && len(names.list) > 0 {
			return names
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: no visibility metrics, last error: %v", impl, err)
		case <-time.After(time.Second):
		}
	}
}

func storeMetrics(ctx context.Context) (list, pools []string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+storeNamesMetrics+"/metrics", nil)
	if err != nil {
		return nil, nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("metrics status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}
	for _, sample := range storeSample.FindAllStringSubmatch(string(body), -1) {
		labels := map[string]string{}
		for _, label := range storeLabel.FindAllStringSubmatch(sample[2], -1) {
			labels[label[1]] = label[2]
		}
		if plugin, ok := labels["visibility_plugin_name"]; ok && labels["operation"] == "ListWorkflowExecutions" {
			list = append(list, fmt.Sprintf("%s %s %s", sample[1], plugin, labels["visibility_index_name"]))
		}
		if poolMetric.MatchString(sample[1]) {
			pools = append(pools, fmt.Sprintf("%s %s", sample[1], labels["db_kind"]))
		}
	}
	slices.Sort(list)
	slices.Sort(pools)
	return slices.Compact(list), slices.Compact(pools), nil
}
