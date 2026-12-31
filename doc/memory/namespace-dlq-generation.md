# Namespace DLQ generation and rollback contract

Source review at `8f5c004a9`, pinned Go `6f1263af4`. Applies to the legacy
SQL namespace replication DLQ (queue type -1). History Queue V2 is separate.

**Decision** — Keep destructive administration gated wherever recycled IDs
are possible. No schema-preserving Rust-only change can guarantee safe refill
while unmodified Go can independently drain and repopulate this queue.
For a future coordinated migration, prefer a durable per-queue counter
serialized with insertion. If old Go must keep writing, enforcement must
also cover its inserts. Neither option alone makes old merges safe.

## Why identity is lost

- [Go SQL](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/persistence/sql/queue.go) and
  [Rust SQL](../../rust/crates/temporal-persistence/src/sql/queue.rs) compute
  an ID from remaining rows. An empty queue restarts at 0. Removing the
  highest row can also erase the allocation history without emptying the
  queue. MySQL's outer MAX can include other queue types once a lower bound
  exists. Do not assume IDs are contiguous or use a neighboring queue as
  durable state. See the [Go MySQL query](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/persistence/sql/sqlplugin/mysql/queue.go).
- [Go tokens](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/persistence/sql/common.go) encode one
  little-endian int64. Both readers replace the exclusive lower bound with
  the supplied token. A cursor issued after old ID 0 is indistinguishable
  from one issued after new ID 0. [Run 53021322015](https://github.com/auenkr/temporal-rs/actions/runs/53021322015)
  observed the old cursor returning 1 and 2 in all 18 PostgreSQL windows.
  A fresh listing returned only 2 in 15 windows. The [read-only inventory](m5-frontend-admin-dlq.md#pre-drain-cursor-and-read-only-refill-reconciliation)
  accounted for all three rows on a frozen refill. It cannot establish
  which effects were applied.
- The ack describes processing progress. Go SQL UpdateDLQAckLevel omits
  the expected metadata version, effectively requiring version 0. Rust
  supplies the version it read. [Go merge](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/namespace/nsreplication/dlq_message_handler.go)
  deletes from the ack through the last applied ID, even if a token skipped
  earlier messages. An empty page leaves its upper ID at 0. [Rust merge](../../rust/crates/temporal-namespace-store/src/replication.rs)
  keeps the ack and deletes only rows matching ID, bytes and encoding.
  Identical redelivery can still match. Neither the ack nor the metadata
  version uniquely identifies an enqueue.

## Allocation choices

| Option | Mixed writers and rollback | Decision |
| --- | --- | --- |
| Rust computes max of live IDs and ack, or keeps a process counter | Go bypasses it. A restart, deleted tail or unchanged ack loses history. | Reject. |
| Keep an anchor row at the ack | Go range deletion and old purge bounds can remove protection or delete unapplied rows. | Reject. |
| Native sequence or reserved ID blocks | Legacy inserts supply explicit IDs. Even upgraded writers can commit out of order. | Insufficient without enforcement and publication ordering. |
| Durable counter updated in the enqueue transaction by each writer | Can return the actual stored ID. Requires upgrading or fencing every writer, including rollback binaries. | Preferred when all writers participate. |
| Database trigger with a transactional counter | Covers explicit inserts from either binary while installed. Legacy callers can report a different ID from the stored row. | Candidate for mixed writes only after schema approval and compatibility checks. |
| Generation plus local ID | Requires generation-aware storage, reads, deletion bounds and tokens. Pinned Go cannot validate the generation. | Requires a coordinated protocol change or fencing legacy access. |

[Earlier persistence fixtures](m8-namespace-replication.md#id-reuse-investigation)
tested the [trigger and anchor prototypes](../../evals/history/testdata/persistence/namespace_dlq_test.go)
on PostgreSQL, MySQL and SQLite in [run 51717437281](https://github.com/auenkr/temporal-rs/actions/runs/51717437281).
The trigger protected finite refill cases. A Go merge starting after an
unapplied page still lost work, and an unbounded purge could hide future
rows. PostgreSQL and MySQL rewrote IDs before insert. SQLite rewrote them
after insert, so an initial key conflict can precede reassignment. MySQL
trigger privileges and actual stored ID reporting remain deployment issues.
These prototypes are test-only. No production migration is approved here.

## Minimum rollout contract

The following are proposed safety conditions derived from the source.
They have not been validated as a complete deployment.

1. **Fence the transition.** Stop writes and destructive operations from
   every owner, including workers, retries and old administrators. Capture
   rows, encodings, metadata and allocation history consistently. Reconcile
   hidden rows against application records before deciding on replay.
   Retire outstanding tokens, saved purge bounds and in-flight requests.
   If legacy callers can still submit them, keep those operations disabled.
2. **Establish a durable floor.** The next ID must exceed 0, every live ID,
   the persisted ack and every previously issued ID or bound still usable.
   Empty tables cannot reconstruct deleted maxima. Where history is unknown,
   require a demonstrable cutover that invalidates all old references or
   block rollout. An ack at signed int64 maximum has no successor. Fail
   closed on exhaustion and require explicit reconciliation, never wrap.
3. **Serialize publication.** Hold a per-queue counter lock through commit
   of the insert, including the first insert into an empty queue. Preserve
   the counter across deletion and drain. A sequence alone lets writer A
   reserve 10, B commit 11, a reader advance to 11, then A commit 10 behind
   the cursor. Gaps are safe only when no smaller ID can appear later.
   Include bounded purge and ack advancement in the coordination or fence
   them. Reject unbounded or speculative future bounds. Preserve guarded
   deletion and prevent merge from skipping an unapplied prefix.
4. **Prove interchangeability before enabling administration.** Require
   mixed Go/Rust concurrent writers, delayed commits, aborted transactions,
   tail deletion, full drain, cross-reader pagination, empty merge, stale
   tokens, stale bounds, restart and rollback on each supported store.
   Compare actual committed IDs and payloads with ordered pages and durable
   effects. Distinguish duplicate deliveries from duplicate enumeration.
   A complete inventory alone cannot authorize replay.
5. **Roll back binaries without rolling back identity.** Retain the counter
   and enforcement across downgrade. Fence any binary that bypasses either.
   Never remove a trigger while relying on it for old writers. On restore
   or failover, reconcile the counter with externally observed IDs and
   outstanding cursors before reopening writes. A database snapshot can
   predate an ID already returned to a caller. If the floor or fencing
   cannot be proved, keep the queue quiescent and retain the snapshot.
