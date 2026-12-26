package metadata_test

import (
	"context"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	commongocql "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
)

func TestMatchingMetadata(t *testing.T) {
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
	rust := func(args ...string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, os.Getenv("RUST_HANDOFF"), args...).CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	rust("init")
	system, err := store.GetNamespace(ctx, &p.GetNamespaceRequest{Name: "temporal-system"})
	require.NoError(t, err)
	detail, err := serializer.NamespaceDetailFromBlob(system.Namespace)
	require.NoError(t, err)
	require.Equal(t, "32049b68-7872-4094-8e63-d0dd59896a83", detail.Info.Id)
	require.Equal(t, "active", detail.ReplicationConfig.ActiveClusterName)
	require.Equal(t, int64(0), system.NotificationVersion)
	ids := map[string]string{}
	for _, name := range []string{"alpha", "zeta", "zz-deleted"} {
		id := uuid.NewString()
		ids[name] = id
		state := enumspb.NAMESPACE_STATE_REGISTERED
		if name == "zz-deleted" {
			state = enumspb.NAMESPACE_STATE_DELETED
		}
		blob, err := serializer.NamespaceDetailToBlob(&pb.NamespaceDetail{Info: &pb.NamespaceInfo{Id: id, Name: name, State: state}, ConfigVersion: 43})
		require.NoError(t, err)
		_, err = store.CreateNamespace(ctx, &p.InternalCreateNamespaceRequest{ID: id, Name: name, Namespace: blob, IsGlobal: true})
		require.NoError(t, err)
	}
	page, err := store.ListNamespaces(ctx, &p.InternalListNamespacesRequest{PageSize: 1})
	require.NoError(t, err)
	require.Len(t, page.Namespaces, 1)
	require.NotEmpty(t, page.NextPageToken)
	path := filepath.Join(t.TempDir(), "token")
	rust("verify", ids["alpha"], uuid.NewString(), hex.EncodeToString(page.NextPageToken), path)
	token, err := os.ReadFile(path)
	require.NoError(t, err)
	page, err = store.ListNamespaces(ctx, &p.InternalListNamespacesRequest{PageSize: 1, NextPageToken: token})
	require.NoError(t, err)
	require.Len(t, page.Namespaces, 1)
	next, err := serializer.NamespaceDetailFromBlob(page.Namespaces[0].Namespace)
	require.NoError(t, err)
	require.Equal(t, "zeta", next.Info.Name)
	rust("finish", ids["alpha"], ids["zeta"])
	for _, req := range []*p.GetNamespaceRequest{{ID: ids["alpha"]}, {Name: "bravo"}} {
		r, err := store.GetNamespace(ctx, req)
		require.NoError(t, err)
		require.True(t, r.IsGlobal)
		require.Equal(t, int64(5), r.NotificationVersion)
		d, err := serializer.NamespaceDetailFromBlob(r.Namespace)
		require.NoError(t, err)
		require.Equal(t, "bravo", d.Info.Name)
		require.Equal(t, int64(44), d.ConfigVersion)
		err = store.UpdateNamespace(ctx, &p.InternalUpdateNamespaceRequest{Id: ids["alpha"], Name: "bravo", Namespace: r.Namespace, NotificationVersion: 4})
		require.ErrorAs(t, err, new(*serviceerror.Unavailable))
	}
	for _, req := range []*p.GetNamespaceRequest{{Name: "alpha"}, {Name: "zeta"}, {ID: ids["zz-deleted"]}} {
		_, err := store.GetNamespace(ctx, req)
		require.ErrorAs(t, err, new(*serviceerror.NamespaceNotFound))
	}
	meta, err := store.GetMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(6), meta.NotificationVersion)
}
