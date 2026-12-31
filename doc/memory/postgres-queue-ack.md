# PostgreSQL queue acknowledgment version boundary

Pinned Go's SQL queue updates the payload and increments the version in one
conditional UPDATE. Rust previously computed the successor before executing
SQL. At BIGINT maximum that can panic in debug builds or wrap in release
builds, even for a stale caller. Incrementing the matched column keeps the
version predicate and makes PostgreSQL reject an overflowing write atomically.
The shared SQL also serves MySQL and SQLite. Overflow behavior is database
specific. No schema or DLQ version policy change is required.

Dispatch Persistence with only postgres_queue_ack enabled. The overlay test
TestRustPostgresQueueAckBoundary seeds the counter on a Go-written row, checks
stale requests, advances it through Rust, and checks both readers after each
writer attempts an overflowing update. It compares Unavailable and persisted
state because driver error strings differ.

[Focused Actions run 52929992047](https://github.com/auenkr/temporal-rs/actions/runs/52929992047)
passed on fcb85970b. Only the PostgreSQL job ran.
