# Cassandra cluster discovery for Matching

`CassandraCluster::new(Arc<Session>)` uses the existing session with its
keyspace selected. The factory owns connection and lifecycle decisions.
Both cluster tables use partition zero. Metadata uses an int partition,
while membership uses a tinyint partition and `(role, host_id)` clustering.
Use the native Cassandra paging state unchanged. Both drivers can continue a
metadata page created by the other driver.

Version zero inserts with IF NOT EXISTS. A versioned update compares the
previous version and increments it in the same lightweight transaction.
A lost comparison is Unavailable in the pinned Go Cassandra store. Missing
metadata is NotFound. Membership uses UUIDs, inet, millisecond timestamps
and whole-second TTL. Read expiry using Cassandra time plus the remaining
TTL of session_start. Cassandra handles pruning. The session and heartbeat
filters use strict greater-than comparisons.

Actions 51937621308 and 51938923201 passed, the latter at d0504cd9 with
format checks and clippy. The Go fixture writes serialized metadata and a
Matching member, Rust reads them, updates and creates metadata, rejects two
stale writes, deletes a row and renews and adds IPv6 members. Go reads the
result and checks conflicts and deletion. The test exchanges page tokens
in both directions and exercises Rust member paging. It checks calculated
expiry, without waiting for physical TTL eviction. This is a single Cassandra
4.1 node with replication factor one. Multi-node failures and clock skew
remain untested. The separate service startup integration belongs to M7.
