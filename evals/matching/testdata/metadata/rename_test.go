package metadata_test

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsregistry"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	commongocql "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
)

func TestInterruptedRename(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cfg := config.Cassandra{Hosts: "127.0.0.1", Port: 9042, Keyspace: "matching_test"}
	logger := log.NewNoopLogger()
	session, err := commongocql.NewSession(func() (*gocql.ClusterConfig, error) {
		return commongocql.NewCassandraCluster(cfg, resolver.NewNoopResolver())
	}, logger, metrics.NoopMetricsHandler)
	require.NoError(t, err)
	store, err := cassandra.NewMetadataStore("active", session, logger)
	require.NoError(t, err)
	defer store.Close()
	serializer := serialization.NewSerializer()
	rust := func(t *testing.T, args ...string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, os.Getenv("RUST_RENAME"), args...).CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	manager := p.NewMetadataManagerImpl(store, serializer, logger, "active")
	for _, writer := range []string{"go", "rust"} {
		for _, retry := range []string{"go", "rust"} {
			t.Run(writer+"-to-"+retry, func(t *testing.T) {
				id := uuid.NewString()
				old, next := "old-"+id, "new-"+id
				detail := &pb.NamespaceDetail{Info: &pb.NamespaceInfo{Id: id, Name: old, State: enumspb.NAMESPACE_STATE_REGISTERED}, Config: &pb.NamespaceConfig{}, ReplicationConfig: &pb.NamespaceReplicationConfig{ActiveClusterName: "active", Clusters: []string{"active"}}}
				blob, err := serializer.NamespaceDetailToBlob(detail)
				require.NoError(t, err)
				_, err = store.CreateNamespace(ctx, &p.InternalCreateNamespaceRequest{ID: id, Name: old, Namespace: blob})
				require.NoError(t, err)
				version := func() int64 {
					meta, err := store.GetMetadata(ctx)
					require.NoError(t, err)
					return meta.NotificationVersion
				}
				before := version()
				if writer == "rust" {
					rust(t, "occupied", id, old, "temporal-system")
					original, err := manager.GetNamespace(ctx, &p.GetNamespaceRequest{ID: id})
					require.NoError(t, err)
					require.Equal(t, old, original.Namespace.Info.Name)
					require.Equal(t, before, version())
				}
				// Reject only the conditional batch, leaving the first write durable.
				if writer == "go" {
					detail.Info.Name = next
					blob, err = serializer.NamespaceDetailToBlob(detail)
					require.NoError(t, err)
					err = store.RenameNamespace(ctx, &p.InternalRenameNamespaceRequest{PreviousName: old, InternalUpdateNamespaceRequest: &p.InternalUpdateNamespaceRequest{Id: id, Name: next, Namespace: blob, NotificationVersion: before - 1}})
					require.ErrorAs(t, err, new(*serviceerror.Unavailable))
				} else {
					rust(t, "interrupt", id, old, next)
				}
				check := func(present, missing string, complete bool) {
					t.Helper()
					var index string
					require.NoError(t, session.Query("SELECT name FROM namespaces_by_id WHERE id=?", id).WithContext(ctx).Scan(&index))
					require.Equal(t, next, index)
					byName, err := manager.GetNamespace(ctx, &p.GetNamespaceRequest{Name: present})
					require.NoError(t, err)
					require.Equal(t, id, byName.Namespace.Info.Id)
					require.Equal(t, present, byName.Namespace.Info.Name)
					_, err = manager.GetNamespace(ctx, &p.GetNamespaceRequest{Name: missing})
					require.ErrorAs(t, err, new(*serviceerror.NamespaceNotFound))
					byID, err := manager.GetNamespace(ctx, &p.GetNamespaceRequest{ID: id})
					if complete {
						require.NoError(t, err)
						require.Equal(t, next, byID.Namespace.Info.Name)
						require.Equal(t, before, byID.NotificationVersion)
					} else {
						require.ErrorAs(t, err, new(*serviceerror.Unavailable))
					}
					registry := nsregistry.NewRegistry(manager, true, "active", dynamicconfig.GetDurationPropertyFn(time.Hour), dynamicconfig.GetBoolPropertyFn(false), metrics.NoopMetricsHandler, logger, namespace.NewDefaultReplicationResolverFactory(), nsregistry.DefaultNamespaceStateChanged)
					registry.Start()
					defer registry.Stop()
					cached, err := registry.GetNamespaceByIDWithOptions(namespace.ID(id), namespace.GetNamespaceOptions{DisableReadthrough: true})
					require.NoError(t, err)
					require.Equal(t, present, string(cached.Name()))
					refreshed, err := registry.RefreshNamespaceById(namespace.ID(id))
					if complete {
						require.NoError(t, err)
						require.Equal(t, present, string(refreshed.Name()))
					} else {
						require.ErrorAs(t, err, new(*serviceerror.NamespaceNotFound))
					}
					current, err := registry.GetNamespaceByID(namespace.ID(id))
					require.NoError(t, err)
					require.Equal(t, present, string(current.Name()))
					ns, err := registry.GetNamespace(namespace.Name(present))
					require.NoError(t, err)
					require.Equal(t, id, string(ns.ID()))
					_, err = registry.GetNamespace(namespace.Name(missing))
					require.ErrorAs(t, err, new(*serviceerror.NamespaceNotFound))
				}
				check(old, next, false)
				rust(t, "split", id, old, next)
				require.Equal(t, before, version())
				request := &p.RenameNamespaceRequest{PreviousName: old, NewName: next}
				if retry == "go" {
					require.NoError(t, manager.RenameNamespace(ctx, request))
				} else {
					rust(t, "retry", id, old, next)
				}
				check(next, old, true)
				rust(t, "complete", id, old, next)
				require.ErrorAs(t, manager.RenameNamespace(ctx, request), new(*serviceerror.NamespaceNotFound))
				require.Equal(t, before+1, version())
				// A stale index must never expose a different namespace's detail.
				alias := uuid.NewString()
				require.NoError(t, session.Query("UPDATE namespaces_by_id SET name=? WHERE id=?", next, alias).WithContext(ctx).Exec())
				rust(t, "mismatch", alias, old, next)
				require.NoError(t, session.Query("DELETE FROM namespaces_by_id WHERE id=?", alias).WithContext(ctx).Exec())
			})
		}
	}
}
