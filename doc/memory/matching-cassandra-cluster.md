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

## Membership expiry and three-node recovery

Actions 51940556585 and 51941530653 passed on disposable Cassandra 4.1
rings. The latter tested 56b7f7c8f, including format checks, Clippy and
reads before each new round of writes. The recovery workflow installs the
pinned Go cluster tables on three nodes in one DC with replication factor
three. Both clients keep their sessions open, using a surviving seed,
LOCAL_QUORUM and LOCAL_SERIAL. Rust uses the store directly.

Each implementation wrote two Matching members with a 10-second TTL. After
four seconds each renewed one of the other implementation's members for
16 seconds and changed its port. Both readers saw all four rows, then only
ports 12 and 13 after the initial TTL, then no rows after the renewed TTL.
No pruning or deletion ran. This demonstrates query-visible expiry and
renewal across the original deadline. It does not measure tombstone removal.

Go wrote odd versions and Rust wrote even versions. Both rejected stale
writes as Unavailable in all three states. After node three was killed and
nodetool reported two up and one down, both clients still read version 2
and ports 5001/6001. They advanced to version 4 and ports 5003/6003 during
the outage. Restarting the same container preserved its disk. With three
nodes up again both clients read the outage state before advancing to
version 6 and ports 5005/6005. No store change was needed.

This tests quorum availability after ring convergence. It does not establish
individual replica convergence, uninterrupted in-flight RPCs, behavior after
loss of quorum or recovery across data centers. Run recovery_test.go only
via matching-cassandra-recovery.yml on its own disposable runner.
