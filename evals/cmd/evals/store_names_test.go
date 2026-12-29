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

var visibilityPluginLabel = regexp.MustCompile(`visibility_plugin_name="([^"]*)"`)

type storeNames struct {
	info    *workflowservice.GetClusterInfoResponse
	admin   *adminservice.DescribeClusterResponse
	metrics []string
}

// TestStoreNames compares what a Go and a Rust Frontend call their stores with each PostgreSQL
// plugin. Everything else is Go, and both use the same databases.
func TestStoreNames(t *testing.T) {
	if os.Getenv("STORE_NAMES") != "1" {
		t.Skip("run through Store names on Actions")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("RESULTS") == "" {
		t.Fatal("requires the dedicated Actions harness")
	}
	for _, plugin := range []string{"postgres12", "postgres12_pgx"} {
		t.Run(plugin, func(t *testing.T) {
			t.Setenv("DBNAME", "store_names_"+plugin)
			t.Setenv("VISIBILITY_DBNAME", "store_names_"+plugin+"_visibility")
			goNames := readStoreNames(t, plugin, cluster.Go)
			rustNames := readStoreNames(t, plugin, cluster.Rust)
			if goNames.info.GetPersistenceStore() == "" || goNames.info.GetVisibilityStore() == "" || len(goNames.metrics) == 0 {
				t.Fatalf("Go reported no store names: %v, metrics %q", goNames.info, goNames.metrics)
			}
			t.Run("GetClusterInfo", func(t *testing.T) { sameResponse(t, goNames.info, rustNames.info) })
			t.Run("DescribeCluster", func(t *testing.T) { sameResponse(t, goNames.admin, rustNames.admin) })
			t.Run("metrics", func(t *testing.T) {
				t.Logf("visibility_plugin_name: Go %q, Rust %q", goNames.metrics, rustNames.metrics)
				if !slices.Equal(goNames.metrics, rustNames.metrics) {
					t.Error("visibility_plugin_name differs")
				}
			})
		})
	}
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
		Env:        append(env, "DB="+plugin),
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
		if err == nil {
			names.metrics, err = visibilityPluginLabels(ctx)
		}
		if err == nil && len(names.metrics) > 0 {
			return names
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: no visibility metrics, last error: %v", impl, err)
		case <-time.After(time.Second):
		}
	}
}

func visibilityPluginLabels(ctx context.Context) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+storeNamesMetrics+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("metrics status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var labels []string
	for _, match := range visibilityPluginLabel.FindAllSubmatch(body, -1) {
		labels = append(labels, string(match[1]))
	}
	slices.Sort(labels)
	return slices.Compact(labels), nil
}
