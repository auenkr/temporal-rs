package deletenamespace

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
	"go.temporal.io/server/common/resolver"
	"google.golang.org/protobuf/proto"
)

// Generate only fixture SQL. Neither activity process has write privileges.
func TestNexusStorageSeed(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	f, err := os.Create(filepath.Join(os.Getenv("RESULTS"), "seed.sql"))
	require.NoError(t, err)
	defer f.Close()
	fmt.Fprintln(f, "INSERT INTO nexus_endpoints_partition_status(version) VALUES(17);")
	for _, n := range []int{4, 1, 3, 2} {
		target := &p.NexusEndpointTarget{Variant: &p.NexusEndpointTarget_Worker_{Worker: &p.NexusEndpointTarget_Worker{
			NamespaceId: fmt.Sprintf("tenant-%d", n), TaskQueue: "evals-only",
		}}}
		if n == 1 {
			target = &p.NexusEndpointTarget{Variant: &p.NexusEndpointTarget_External_{External: &p.NexusEndpointTarget_External{Url: "https://example.invalid"}}}
		}
		data, err := proto.Marshal(&p.NexusEndpoint{Spec: &p.NexusEndpointSpec{Name: fmt.Sprintf("endpoint-%d", n), Target: target}})
		require.NoError(t, err)
		fmt.Fprintf(f, "INSERT INTO nexus_endpoints(id,data,data_encoding,version) VALUES(uuid_send('10000000-0000-4000-8000-%012d'::uuid),decode('%x','hex'),'Proto3',%d);\n", n, data, n)
	}
}

type tracedNexusReader struct {
	persistence.NexusEndpointManager
	pages [][]any
}

func (r *tracedNexusReader) ListNexusEndpoints(ctx context.Context, req *persistence.ListNexusEndpointsRequest) (*persistence.ListNexusEndpointsResponse, error) {
	res, err := r.NexusEndpointManager.ListNexusEndpoints(ctx, req)
	if err != nil {
		return nil, err
	}
	entries := [][]any{}
	for _, e := range res.Entries {
		entries = append(entries, []any{e.Id, e.Version, e.Endpoint.Spec.Name})
	}
	r.pages = append(r.pages, []any{req.LastKnownTableVersion, req.PageSize, string(req.NextPageToken), res.TableVersion, entries, string(res.NextPageToken)})
	return res, nil
}

func TestNexusStorageRead(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	logger := log.NewNoopLogger()
	serializer := serialization.NewSerializer()
	var rows [][]any
	for _, db := range []string{"worker_nexus_empty", "worker_nexus_seeded"} {
		factory := sql.NewFactory(config.SQL{
			PluginName: "postgres12", DatabaseName: db, User: "nexus_reader", Password: "reader",
			ConnectAddr: "127.0.0.1:5432", ConnectProtocol: "tcp", MaxConns: 3, MaxIdleConns: 1,
		}, resolver.NewNoopResolver(), "active", logger, metrics.NoopMetricsHandler, serializer)
		t.Cleanup(factory.Close)
		store, err := factory.NewNexusEndpointStore()
		require.NoError(t, err)
		reader := &tracedNexusReader{NexusEndpointManager: persistence.NewNexusEndpointManager(store, serializer, logger)}
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestActivityEnvironment()
		var size int
		var bypass bool
		component := &deleteNamespaceComponent{
			nexusEndpointManager: reader, logger: logger,
			allowDeleteNamespaceIfNexusEndpointTarget: func() bool { return bypass },
			nexusEndpointListDefaultPageSize:          func() int { return size },
		}
		env.RegisterActivity(component.deleteNamespaceLocalActivities())
		check := func(id string, pageSize int, allow bool, wantPages int, match string) {
			size, bypass = pageSize, allow
			reader.pages = [][]any{}
			_, err := env.ExecuteActivity("ValidateNexusEndpointsActivity", namespace.ID(id), namespace.Name("evals-source"))
			chain := [][]any{}
			if match != "" {
				var app *temporal.ApplicationError
				require.ErrorAs(t, err, &app)
				require.Equal(t, "FailedPrecondition", app.Type())
				require.True(t, app.NonRetryable())
				require.Equal(t, "cannot delete a namespace that is a target of a Nexus endpoint "+match, app.Message())
				chain = append(chain, []any{app.Type(), app.NonRetryable(), app.Message()})
			} else {
				require.NoError(t, err)
			}
			require.Len(t, reader.pages, wantPages)
			rows = append(rows, []any{db, id, size, bypass, reader.pages, chain})
		}
		if db == "worker_nexus_empty" {
			check("tenant-4", 2, false, 1, "")
			continue
		}
		check("tenant-2", 2, false, 1, "endpoint-2")
		check("tenant-4", 1, false, 4, "endpoint-4")
		check("tenant-4", 2, false, 2, "endpoint-4")
		check("tenant-4", 3, false, 2, "endpoint-4")
		check("missing", 2, false, 3, "")
		check("missing", 3, false, 2, "")
		check("tenant-4", 1, true, 0, "")
	}
	data, err := json.Marshal(rows)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "go.json"), data, 0600))
}
