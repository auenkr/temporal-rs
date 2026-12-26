# Matching Cassandra leases

Base `150e81c03fb8327e3cb69c3ed53b8516bca6bffa`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Go's client factory includes
Cassandra by default, or with `temporal_with_cassandra` in a `temporal_minimal`
build. `NewTaskStore` and `NewFairTaskStore` select different tables on the
same session. They are not fallback replicas of one another.

Rust `temporal-server/src/startup/persistence.rs` rejects Cassandra as a main
store before starting Matching. The SQL connector supports `postgres12`,
`postgres12_pgx`, `mysql8` and `sqlite`. Parsing a Cassandra config or finding
its keyspace in cluster config does not imply support. Do not enable the
server backend until task and user-data rows, shared namespace/cluster stores,
schema checks and connection settings are available.

`temporal-matching-cassandra` implements the lease part of `TaskStore` against
a supplied session with a selected keyspace. Matching takeover reads the
lease, conditionally creates a missing queue or increments its range using
the previous range as fence. Metadata lives at type 1, ID -12345, pass 0 on
`tasks_v2` only. `tasks` sticky renewal also refreshes the primary-key row
marker and metadata together with a TTL in a conditional batch. No TTL is
applied on creation or to fairness renewals. Listing queues returns Unavailable
as in Go. Task rows and user-data APIs explicitly return Unimplemented. LWT
conflicts match the error class but not all driver-dependent previous columns.

`matching-cassandra.yml` uses a disposable single-node Cassandra and the two
tables from the pinned Go schema. The Go control and Rust example use their
respective task managers and serializers. Same keys, distinct initial ranges
exercise isolation, normal/sticky handoff, duplicate create, stale renewal and
delete, Rust-created queues and deletion. Check TTL on range, payload and
encoding after creation and each implementation's renewal. An exclusive worker
assignment must survive with no TTL, even with an expiry in the protobuf.
No Rust service other than Matching
is involved; these are backend comparisons, not a running cluster swap.
