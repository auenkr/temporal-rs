# Namespaces and clusters (`rust/crates/temporal-namespace`)

Ports `common/namespace`, its registry (`nsregistry`) and `common/cluster/metadata.go`. Frontend,
history, matching and worker use it, so it has no types of a single service.

| Go | Rust |
| --- | --- |
| `namespace.Namespace` | `Namespace`, immutable, shared as `Arc` |
| `nsregistry.NewRegistry` | `Registry::new`, `start`, `stop` |
| `GetNamespace`, `GetNamespaceByID` | `by_name`, `by_id` |
| `GetNamespaceWithOptions(DisableReadthrough)` | `cached`, which returns an `Option` |
| `RefreshNamespaceById` | `refresh_by_id` |
| `RegisterStateChangeCallback(key, cb)` | `register_callback(name, cb)`, returns the ID to unregister with |
| `cluster.Metadata` | `Metadata::new`, `start`, `stop` |
| `ClusterNameForFailoverVersion` | `cluster_name_for_failover_version` |
| `RegisterMetadataChangeCallback` | `register_callback`; changes are a map of cluster name to `{old, new}` |
| `ValidateClusterInformation` | `cluster::validate_cluster_information` |
| `IsReplicationEnabledForCluster` | `ClusterInformation::is_replication_enabled` |

Persistence is behind the traits `NamespacePersistence` and `ClusterMetadataPersistence`. The crate
`temporal-namespace-store` implements them on the persistence managers (`Namespaces`, `Clusters`) and sets
the caller type for the persistence rate limits. It is separate so that services which only use the
registry do not depend on persistence. It also has `SearchAttributes`, on which
`temporal_searchattribute::CachedManager` keeps the custom search attributes of the cluster. `TestRustNamespaceRegistry` and `TestRustClusterMetadata` in
`temporal-persistence-interop` compare both caches with Go's on data written by Go, on all three databases.

Differences from Go:

- Failures of `start`, on which Go ends the process, are returned. The server must then exit.
- The registry does not watch the database. In Go every store returns `ErrWatchNotSupported`, so the
  tests of `registry_watch_test.go` do not apply.
- The replication resolver is an extension point in Go whose only implementation ignores the business
  ID. `Namespace` has its results as plain properties.
- Callbacks run without a lock held, so a callback may still be called once after it was unregistered.
- `GetPingChecks`, the deadlock detector's hook, is not ported.

Deliberate difference from Go: a lookup reports `NamespaceNotFound` only if the row is missing. Go
reports every failure that way, for example a timeout, and marks this as a defect (`TODO` in
`getNamespaceByIDPersistence`, `nsregistry/registry.go`). It can lose data: `getRetention` in
`service/history/workflow/task_generator.go` uses the default retention for `NamespaceNotFound`, so a
database outage could delete a closed workflow too early, and several transfer task executors treat
that error as final. Rust returns the error of the database, and `Unavailable` after a timeout, so
callers of the frontend see a retryable error during an outage. As in Go, only a missing row is
remembered, for one second.

Other crates rely on this, and tests cover it:

- The registry updates its cache before it calls back, and holds no lock meanwhile. Matching reads
  `cached` under its partitions lock and would otherwise miss a failover or deletion.
- `Registry::cached`, `Namespace::is_active_in` and `Metadata::current_cluster_name` are synchronous.

`NamespaceRecord`, `ClusterMetadataRecord` and `Namespace` are for reading only. They lose fields that a
newer Go server wrote, so updates go through the persistence managers, which keep them.
