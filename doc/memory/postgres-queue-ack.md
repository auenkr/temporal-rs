# SQL queue acknowledgment version boundary

Pinned Go's SQL queue updates the payload and increments the version in one
conditional UPDATE. Rust previously computed the successor before executing
SQL. At BIGINT maximum that can panic in debug builds or wrap in release
builds, even for a stale caller. Incrementing the matched column keeps the
version predicate and makes PostgreSQL reject an overflowing write atomically.
The shared SQL also serves MySQL and SQLite. Overflow behavior is database
specific. No schema or DLQ version policy change is required.

Dispatch Persistence with only postgres_queue_ack enabled for PostgreSQL or
only other_queue_ack for MySQL and SQLite. The overlay test
TestRustQueueAckBoundary seeds the counter on a Go-written row, checks
stale requests, advances it through Rust, and checks both readers after each
writer attempts an overflowing update. It compares Unavailable and persisted
state because driver error strings differ.

[Focused Actions run 52929992047](https://github.com/auenkr/temporal-rs/actions/runs/52929992047)
passed on fcb85970b. Only the PostgreSQL job ran.

[MySQL and SQLite run 52930918827](https://github.com/auenkr/temporal-rs/actions/runs/52930918827)
passed on 97ccf98f8. Both readers saw the original version and payload after
each rejected stale write. MySQL rejected overflow with Unavailable and
preserved the last valid write, as PostgreSQL did.

SQLite commits both writers' overflowing updates, storing 2^63 as REAL.
Go cannot scan this into int64. Use a checked SQLx read for SQLite queue
versions because the generic unchecked integer decoder can clamp REAL to
MaxInt64. Both readers now report Unavailable. The eval restores only a
REAL counter above MaxInt64 to verify each committed payload. This repair
is test-only. Production retains pinned Go's unreadable overflow state.
