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
reserves the ID first and can resume the same reservation. A rename commits
the name partition before updating the index, so a stale CAS cannot redirect
an ID. A connection failure between these writes can still require index repair.
The implementation checks the row ID on update and delete. Scylla 1.10 uses
`PagingState::new_from_raw_bytes` and a `Statement` for dynamic batch text.

Run `matching-cassandra-metadata.yml` on Actions. It extracts the two tables
from the pinned Go schema and runs the Go store against the same Cassandra 4.1
keyspace as the Rust manager. The control sends a one-row Go token to Rust,
which skips the metadata row and returns a continuation to Go. It also checks
system bootstrap twice, stale versions, ID and name conflicts, rename, physical
deletes and one-row registry pages with and without deleted namespaces.
