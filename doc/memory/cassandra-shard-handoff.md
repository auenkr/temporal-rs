# Cassandra shard ownership

The SQL metadata work is separate. This delta starts at 2581db6ce.
Pinned Go 6f1263af4e13f70502187053004d4680d582e043 defines the key in
common/persistence/cassandra/execution_store.go, reads and writes in
shard_store.go, and the ownership check in mutable_state_store.go.

## Factory boundary

The Cassandra factory already provides classic and fair task stores,
namespace metadata, cluster metadata and membership, Nexus endpoints and
the namespace replication queue. It now provides the complete ShardStore
through the existing shared session. Startup passes the configured current
cluster to the factory. The legacy session-only constructor has no cluster
name. ShardManager uses the same persistence trait and protobuf serializer
as SQL. This is a store and manager path, not a runnable Cassandra History
service. The [execution store follow-up](cassandra-execution-handoff.md) adds partial ExecutionStore support. QueueV2 was added in the same follow-up series. Other
legacy queue types remain rejected. Keep the Matching-only startup check
until all required service dependencies and interoperability are covered.

## Conditional writes

Shard rows share executions with workflow and task rows. Use shard_id,
type 0, the three reserved IDs, visibility_ts 946684800000 (UTC 2000-01-01)
and task_id -11. An initial miss without an initializer returns NotFound.
Run the initializer once and insert IF NOT EXISTS. A loser rereads the
winner without invoking the initializer again. Update the blob, encoding
and range in a single IF range_id statement. Ownership assertion is Go's
conditional self-write of range_id. A failed condition returns
ShardOwnershipLost with the requested shard ID. Driver-specific previous
column diagnostics are omitted. Database transport errors currently use
the crate's Unavailable conversion. The fixture does not establish timeout
or overload equivalence, multi-node quorum behavior or partition recovery.

## Reproduction

Dispatch matching-cassandra-cluster.yml with shards=true. It installs the
pinned schema in a fresh single-node Cassandra 4.1 keyspace, passes the
schema 1.13 check and uses real Go and Rust drivers. The first attempt
[53148082126](https://github.com/auenkr/temporal-rs/actions/runs/53148082126)
filtered out the advertised container address by restricting the fixture
to the loopback seed. Use normal discovery on this isolated network.

Go creates shard 41 at range 7. Rust reads and advances it, retaining a
replication acknowledgement. Rust creates 42 after verifying missing-row
behavior. A file barrier inside the initializer for 43 lets Go create it
between Rust's read and conditional insert. Rust must return the Go blob
and verify its range. Go then reads all three, checks stale ownership and
failed updates, and successfully takes over at ranges 9, 12 and 14.

[Actions 53149319601](https://github.com/auenkr/temporal-rs/actions/runs/53149319601)
passed at aaa11126a456d237d1d201553471cd08647830ee, including the live
handoff, example Clippy with warnings denied, Rust and Go formatting
checks and cargo check of the server library.
