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

## Concurrent acknowledgment updates

Dispatch Persistence with only queue_ack_contention enabled to run
TestRustQueueAckContention. Two writers start at a barrier with distinct
payloads and the same expected version. Each round requires one success.
The loser and both stale retries must return serviceerror.Unavailable with
"UpdateAckLevel operation encountered concurrent write." Both readers must
then see the winning payload and encoding and exactly one version increment.

[Focused Actions run 52931845158](https://github.com/auenkr/temporal-rs/actions/runs/52931845158)
passed on ac5791b27. Go and Rust won 18 and 6 rounds on PostgreSQL, 24 and
0 on MySQL, and 23 and 1 on SQLite. The bridge adds a process round trip,
so winner counts are diagnostic. MySQL covered Rust as a stale contender
only in this run. The boundary eval separately covers a successful Rust
write on MySQL. No production or schema change was needed for contention.

## Controlled MySQL Rust winner

[MySQL-only Actions run 52933035691](https://github.com/auenkr/temporal-rs/actions/runs/52933035691)
passed on 157b3b052. Dispatch Persistence with only mysql_queue_ack_ordered
enabled to run TestRustMySQLQueueAckOrdered. A third transaction locks the
fresh queue_metadata row with SELECT FOR UPDATE. The test observes one
waiting record-lock transaction in performance_schema.data_locks after
starting Rust, then two after starting Go, before releasing the row. The
disposable MySQL test user needs visibility into that table.

Rust alone succeeded at version 0. Go returned Unavailable with the exact
concurrent-write message. Both readers saw version 1 and Rust's Proto3
payload. This verifies the Rust winner with a competing Go writer under
controlled arrival order. It does not change the 24 Go wins in the free
races or establish a general InnoDB scheduling guarantee.

## Rollback with a competing writer

[Focused run 52934257188](https://github.com/auenkr/temporal-rs/actions/runs/52934257188)
passed both TestRustQueueAckRollback subtests on PostgreSQL, MySQL and
file-backed SQLite at 182cd3f33. Dispatch Persistence with only
queue_ack_rollback enabled. GoRollback holds a pinned Go SQL plugin
UpdateQueueMetadata transaction. RustRollback holds the equivalent
conditional UPDATE on the Rust interop server's SQL transaction. The
holders use explicit transactions because the store API commits on success.
The dedicated Rust connection acknowledges both the provisional write and
the explicit rollback. No production hooks or schema changes are involved.

The other language calls its regular UpdateAckLevel with expected version
zero while the provisional write is open. PostgreSQL reports a blocked
UPDATE in pg_stat_activity and MySQL reports a waiting record lock in
performance_schema.data_locks. SQLite has no corresponding catalog. Its
successful provisional UPDATE holds the writer lock and the competing call
must remain pending for 250 ms. That interval cannot prove when the second
process reached SQLite. After rollback the waiter must succeed without a
caller retry. Both readers saw only the waiter's Proto3 payload at version 1
in all six cases. No SQL compatibility fix was needed.
