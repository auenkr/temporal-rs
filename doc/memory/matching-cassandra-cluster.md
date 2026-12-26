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

## Quorum loss and interrupted writes

Actions 51943200270 and 51944738318 passed the recovery workflow. The latter
verified 7515347dc, including formatting, Clippy, the original TTL and
single-node cases, and TestQuorum. Use the pinned Go submodule and the
isolated three-node runner. Go and Rust each maintain one session, write an
independent version-1 metadata row and Matching member, and read both pairs.
The fixture pauses all nodes, polls both Rust write futures to Pending and
checks that both Go calls remain outstanding for 300 ms. It kills the two
non-seeds, resumes the seed, and waits for one up and two down. This checks
pending client calls without claiming every coordinator received a request.

Once down, both stores returned Unavailable for metadata and membership reads,
conditional saves and membership upserts. Go reported unsatisfied LOCAL_SERIAL
or LOCAL_QUORUM. Rust reported a broken connection pool. The shared error
category does not demonstrate identical driver behavior. Interrupted Rust
writes reported connection resets (Unavailable) in both runs. Go's conditional
save returned TimeoutError twice. Its membership write returned Unavailable
on reset in the first run and TimeoutError in the second. Different coordinator
selection and transport failures prevent inferring a one-to-one error mapping.

After all three nodes rejoined, both clients compared both metadata blobs,
versions and member ports before any application retry. In 51943200270 all
four values remained original. In 51944738318 both versions remained 1,
but the timed-out Go upsert was visible at 4102. Rust's member remained at
4201. The fixture skipped the visible Go upsert and retried only both CAS
operations and the Rust member update. Both clients then read version 2
for both rows and ports 4102 and 4202. No outage-only port was observed.

A failed write can be visible after recovery. Read before retrying and
reconcile each key independently. These are quorum snapshots after ring
convergence, not a guarantee against delayed hints or unresolved Paxos
proposals. No same-coordinator comparison, replica-by-replica inspection,
production retry policy or multi-DC failover was tested.
