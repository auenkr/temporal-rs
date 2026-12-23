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

Persistence is behind the traits `NamespacePersistence` and `ClusterMetadataPersistence`. Whoever
implements them sets the caller type for the persistence rate limits, which is written on each trait.

Differences from Go:

- Failures of `start`, on which Go ends the process, are returned. The server must then exit.
- The registry does not watch the database. In Go every store returns `ErrWatchNotSupported`, so the
  tests of `registry_watch_test.go` do not apply.
- The replication resolver is an extension point in Go whose only implementation ignores the business
  ID. `Namespace` has its results as plain properties.
- Callbacks run without a lock held, so a callback may still be called once after it was unregistered.
- `GetPingChecks`, the deadlock detector's hook, is not ported.

Kept from Go on purpose: a lookup that fails for any reason, also a database error, reports that the
namespace was not found. Only a namespace that is really missing is remembered as such for a second.
