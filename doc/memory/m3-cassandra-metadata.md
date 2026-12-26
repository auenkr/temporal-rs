# Matching namespace metadata on Cassandra

Use `metadata::CassandraMetadata::new(Arc<Session>)` with the session already
bound to the Temporal keyspace. Pass the store to the existing MetadataManager.
It owns protobuf conversion, cluster defaults, system namespace initialization
and deleted-row filtering. The store uses partition zero and excludes the
`temporal-namespace-metadata` row from pages. A fresh table has version zero.
The first conditional write compares against null. Each successful create,
update or rename records the old version and advances the sentinel in the same
conditional batch. A physical delete does not advance it.

Cassandra cannot transact across the ID index and the name partition. A create
reserves the ID first and can resume the same reservation. A rename updates
`namespaces_by_id` first, as in pinned Go `common/persistence/cassandra/metadata_store.go`.
The conditional batch then inserts the new name, removes the old name and
advances the metadata version. The earlier Rust order could leave the old
name missing after an interruption, preventing a manager retry.
The implementation checks the row ID on update and delete. Scylla 1.10 uses
`PagingState::new_from_raw_bytes` and a `Statement` for dynamic batch text.

Run `matching-cassandra-metadata.yml` on Actions. It extracts the two tables
from the pinned Go schema and runs the Go store against the same Cassandra 4.1
keyspace as the Rust manager. The control sends a one-row Go token to Rust,
which skips the metadata row and returns a continuation to Go. It also checks
system bootstrap twice, stale versions, ID and name conflicts, rename, physical
deletes and one-row registry pages with and without deleted namespaces.

## Interrupted rename

`TestInterruptedRename` uses a stale notification version to reject the actual
Cassandra batch after the ID update. This reproduces the durable state at the
write boundary without timing a process kill. Each of the four Go/Rust writer
and retry pairs uses a fresh ID. The test recreates the Go registry and starts
fresh Rust processes on both sides of the retry. It exercises the production
registries used by Matching, without booting a full Matching server or
restarting Cassandra.

| Read | After rejected batch | After manager retry |
| --- | --- | --- |
| Name partition | Old name only | New name only |
| ID index | New name | New name |
| Direct manager ID lookup | Unavailable | New name |
| Registry ID after startup from list | Old name | New name |
| Forced registry ID refresh | Go NamespaceNotFound, Rust Unavailable | New name |
| Metadata version | Unchanged | Advanced once |

Restarting the registry does not repair the index. With an unclaimed target,
retry the rename using the original name and a freshly read version. Repeating
that request after success returns NamespaceNotFound for the old name. Verify
both names and the ID before treating an ambiguous result as success.

Go `nsregistry.getNamespaceByIDPersistence` masks a failed ID read as a
missing namespace. The Rust registry deliberately preserves storage errors
so History cannot apply default retention during an outage. Both keep the
loaded entry after a failed refresh. Rust additionally checks the source ID
and occupied target before changing the index and rejects a mismatched row
on ID reads. These checks cannot serialize competing cross-partition writes.
An intervening claim on the new name or a concurrent rename needs operator
inspection. Do not assume a retry can resolve conflicting ownership.
