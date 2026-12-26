// Exercise pinned Go's two-write rename only in the disposable RPC keyspaces.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/config"
	serverlog "go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/cassandra"
	cg "go.temporal.io/server/common/persistence/nosql/nosqlplugin/cassandra/gocql"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/resolver"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	keyspace := os.Getenv("DBNAME")
	if len(os.Args) != 4 || (keyspace != "temporal_rename_rpc_go" && keyspace != "temporal_rename_rpc_rust") {
		return errors.New("requires disposable rename fixture")
	}
	mode, old, id := os.Args[1], os.Args[2], os.Args[3]
	if _, err := uuid.Parse(id); err != nil || old != "evals-rename-"+id {
		return errors.New("unexpected fixture name")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	hosts := "127.0.0.1"
	if os.Getenv("RPC_QUORUM") == "true" {
		hosts = os.Getenv("SEED")
	}
	logger := serverlog.NewNoopLogger()
	session, err := cg.NewSession(func() (*gocql.ClusterConfig, error) {
		return cg.NewCassandraCluster(config.Cassandra{Hosts: hosts, Port: 9042, Keyspace: keyspace, DisableInitialHostLookup: mode == "outage"}, resolver.NewNoopResolver())
	}, logger, metrics.NoopMetricsHandler)
	if err != nil {
		return err
	}
	store, err := cassandra.NewMetadataStore("active", session, logger)
	if err != nil {
		return err
	}
	defer store.Close()
	serializer := serialization.NewSerializer()
	manager := p.NewMetadataManagerImpl(store, serializer, logger, "active")
	if mode == "outage" && os.Getenv("RPC_QUORUM") == "true" {
		nsID := os.Getenv("PROBE_ID")
		if _, err := uuid.Parse(nsID); err != nil {
			return err
		}
		for attempt := 1; attempt <= 3; attempt++ {
			_, err = store.GetNamespace(ctx, &p.GetNamespaceRequest{ID: nsID})
			log.Printf("GetNamespace id=%s attempt=%d storage=%T %v", nsID, attempt, err, err)
			if !errors.As(err, new(*p.TimeoutError)) || ctx.Err() != nil {
				break
			}
		}
		if !errors.As(err, new(*serviceerror.Unavailable)) || !strings.Contains(err.Error(), "LOCAL_QUORUM") {
			return fmt.Errorf("expected failed quorum read, got %v", err)
		}
		return nil
	}
	row, err := manager.GetNamespace(ctx, &p.GetNamespaceRequest{Name: old})
	if err != nil {
		return err
	}
	next := old + "-new"
	nsID := row.Namespace.Info.Id
	switch mode {
	case "healthy":
		byID, err := manager.GetNamespace(ctx, &p.GetNamespaceRequest{ID: nsID})
		if err != nil {
			return err
		}
		if byID.Namespace.Info.Name != old || byID.Namespace.Info.Id != nsID {
			return errors.New("bad index")
		}
		fmt.Print(nsID)
		return nil
	case "interrupt":
		meta, err := store.GetMetadata(ctx)
		if err != nil {
			return err
		}
		row.Namespace.Info.Name = next
		blob, err := serializer.NamespaceDetailToBlob(row.Namespace)
		if err != nil {
			return err
		}
		err = store.RenameNamespace(ctx, &p.InternalRenameNamespaceRequest{
			PreviousName: old,
			InternalUpdateNamespaceRequest: &p.InternalUpdateNamespaceRequest{
				Id: nsID, Name: next, Namespace: blob, NotificationVersion: meta.NotificationVersion - 1,
			},
		})
		if !errors.As(err, new(*serviceerror.Unavailable)) {
			return fmt.Errorf("expected rejected batch, got %v", err)
		}
	case "verify":
	case "retry":
		if err := manager.RenameNamespace(ctx, &p.RenameNamespaceRequest{PreviousName: old, NewName: next}); err != nil {
			return err
		}
	default:
		return errors.New("unexpected mode")
	}
	var index string
	if err := session.Query("SELECT name FROM namespaces_by_id WHERE id=?", nsID).WithContext(ctx).Scan(&index); err != nil || index != next {
		return fmt.Errorf("unexpected index %q: %v", index, err)
	}
	byID, err := manager.GetNamespace(ctx, &p.GetNamespaceRequest{ID: nsID})
	missing := next
	if mode == "retry" {
		missing = old
		if err != nil || byID.Namespace.Info.Name != next || byID.Namespace.Info.Id != nsID {
			return fmt.Errorf("ID lookup after retry: %v", err)
		}
	} else if !errors.As(err, new(*serviceerror.Unavailable)) {
		return fmt.Errorf("expected split index, got %v", err)
	}
	if _, err := manager.GetNamespace(ctx, &p.GetNamespaceRequest{Name: missing}); !errors.As(err, new(*serviceerror.NamespaceNotFound)) {
		return fmt.Errorf("expected missing name %s, got %v", missing, err)
	}
	fmt.Print(nsID)
	return nil
}
