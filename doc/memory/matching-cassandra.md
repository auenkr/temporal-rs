# Matching Cassandra persistence

Base `150e81c03fb8327e3cb69c3ed53b8516bca6bffa`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Go's client factory includes
Cassandra by default, or with `temporal_with_cassandra` in a `temporal_minimal`
build. `NewTaskStore` and `NewFairTaskStore` select different tables on the
same session. They are not fallback replicas of one another.

`temporal-server/src/startup/persistence.rs` restricts what may
start on a Cassandra main store. Matching, History and Frontend each start
alone, the latter two only in [verified configurations](cassandra-startup.md).
Other services must be Go in this fixture. Visibility is independent (PostgreSQL in the comparison).
The Matching factory supplies task stores, namespace metadata, cluster
metadata and membership, Nexus endpoints and the namespace replication
queue. It now provides [shard ownership](cassandra-shard-handoff.md). [Execution storage](cassandra-execution-handoff.md) is partial. [QueueV2 and replication DLQ](cassandra-execution-handoff.md) now have store-level coverage.
The connector checks `schema_version.curr_version` against Go's 1.13,
defaults to local quorum and local serial, and supports verified TLS,
per-host pools and discovery filters. See [connection settings](matching-cassandra-config.md)
for driver differences and unsupported combinations.

`temporal-matching-cassandra` implements the lease part of `TaskStore` against
a supplied session with a selected keyspace. Matching takeover reads the
lease, conditionally creates a missing queue or increments its range using
the previous range as fence. Metadata lives at type 1, ID -12345, pass 0 on
`tasks_v2` only. `tasks` sticky renewal also refreshes the primary-key row
marker and metadata together with a TTL in a conditional batch. No TTL is
applied on creation or to fairness renewals. Listing queues returns Unavailable
as in Go. LWT
conflicts match the error class but not all driver-dependent previous columns.

`matching-cassandra.yml` uses a disposable single-node Cassandra and tables
from the pinned Go schema. The Go control and Rust example use their
respective task managers and serializers. Same keys, distinct initial ranges
exercise isolation, normal/sticky handoff, duplicate create, stale renewal and
delete, Rust-created queues and deletion. Check TTL on range, payload and
encoding after creation and each implementation's renewal. An exclusive worker
assignment must survive with no TTL, even with an expiry in the protobuf.

Task row type is the subqueue shifted left two bits. Task writes and the
range guard are one conditional batch, including metadata only when
requested. Classic expiry rounds up to whole seconds (minimum 1, omit above
315360000); fair rows have no TTL. Classic completion rejects a range
condition, matching the Go API: it is **not** fenced. Fair completion can
atomically fence a `(type,pass,task_id)` range tombstone. Both return -1
instead of a delete count. Page tokens are opaque Cassandra paging states,
not IDs. The control reads one page each in Go, Rust, then Go, and starts
a second Rust process after Go has taken ownership back.

Queue user data is partitioned by namespace, using an empty build ID for
the versioned row. Build mappings and versions commit together. Conflict
versions come from the failed conditional batch, not a later read. Nexus
uses partition 0 and a nil UUID status row to fence endpoint writes.
Replication uses queue 1 and DLQ -1, with both the legacy ack map and JSON
metadata. Message IDs can be reused after the queue empties, so deletion
of previously read DLQ entries compares payload and encoding as well as ID.

The separate cluster job runs on manual dispatch or a branch push tagged
`[cluster]`. `evals/matching/cassandra.sh` installs independent keyspaces
and visibility databases for all-Go and Rust-Matching runs. The harness
uses a copy of the pinned embedded template with only its main PostgreSQL
store replaced by Cassandra. It checks process identity, workflow and
activity completion, Matching restart and restart with persisted backlog.
An isolated manager comparison is not evidence of a service swap. The
single-node fixture does not prove multi-DC consistency or failover.

Actions 51938923538 (`c12ea348`) passed the four scenarios plus a separate
`build_handoff` comparison with legacy compatibility enabled. The candidate
starts Rust Matching and replaces it with Rust, Go, then Rust, checking the
new PID and executable each time. Each takeover begins with two workflow
tasks confirmed in the backlog. The successor must preserve compatible sets,
reject stale build a1, deliver to successor a2 and route fresh work to b1.
Actions 51939388705 (`c44845cd`) passed all three integrated Go store
controls, format checks and Clippy. These checks cover an isolated replication
queue, not replication across running global namespaces. The service runs
use ordinary classic queues; fair-store interoperability is exercised
directly through both languages' persistence managers.

Live global queue coverage is recorded in [Matching replication](matching-replication.md#cassandra-primary-with-postgresql-visibility). Actions 51945023434 and 51946305388 cover all four Matching language directions with Cassandra primary and PostgreSQL visibility, including consumer recovery and an isolated delayed partition.

For two global Temporal clusters on a shared three-node RF3 ring, see [replica loss, rejoin and reverse publication](matching-replication.md#global-matching-during-loss-and-return-of-a-cassandra-replica).

[Destination quorum loss with live replication](matching-replication.md#destination-quorum-loss-with-a-live-replication-consumer) isolates the source Cassandra store and records both acknowledgment formats, readback and dispatch.
