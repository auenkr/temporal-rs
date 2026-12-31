# Namespace DLQ generation and rollback contract

Source review at `8f5c004a9`, pinned Go `6f1263af4`. Applies to the legacy
SQL namespace replication DLQ (queue type -1). History Queue V2 is separate.

**Decision** — Keep destructive administration gated wherever recycled IDs
are possible. No schema-preserving Rust-only change can guarantee safe refill
while unmodified Go can independently drain and repopulate this queue.
For a future coordinated migration, prefer a durable per-queue counter
serialized with insertion. If old Go must keep writing, enforcement must
also cover its inserts. Neither option alone makes old merges safe.

## Migration and rollback decision checklist

**Current decision through `6cd928fee` — hold mixed-version cutover.**
The prototypes below are disposable experiments. No deployed enforcement
or complete owner inventory has been demonstrated. Use a separate evidence
record for each queue, cluster, proposed release and rollback target.

| Stage | Required evidence before proceeding | Reason to stop |
| --- | --- | --- |
| Establish a baseline | Freeze changes, preserve a consistent snapshot of rows, ack, history and external references. Reconcile hidden rows with application records. | [15 of 18 frozen windows](#frozen-postgresql-windows) hid rows. The other three still lacked evidence. |
| Verify every writer | Account for workers, direct inserts, repair and rollback paths. Prove ordered allocation survives drain and restore. Verify the stored ID is reported only after commit. | [Legacy Go returned 1 for ID 200](#postgresql-committed-id-reporting). A counter alone cannot prove correct reporting. |
| Retire old references | Inventory cached tokens, scheduled purges, in-flight requests and saved bounds. Require purpose and generation checks or fence the path. | [Identical token bytes](#generation-bound-handles-and-legacy-bypass) can identify different refills. A fresh listing cannot retire old callers. |
| Verify invalidation | Demonstrate atomic invalidation on every reusable-ID transition, rollback of failed mutations and durable nonregression after restore. | One untracked drain let obsolete handles target replacement rows. |
| Rehearse downgrade | Evaluate the exact older binary with the allocator and validation controls retained. Prove independent fencing of every unsupported operation and old connection before changing owners. | An old binary may retain allocation enforcement yet ignore generation checks. Stop if either proof is absent. |
| Reassess after transfer | Compare the durable floor, ordered labels, ack, hidden inventory, generation and retained references against the baseline before reopening affected paths. | Unexplained divergence, unknown commit outcomes or missing evidence require continued quiescence and investigation. |

If a prerequisite fails mid-transition, retain the snapshot, counter,
generation records and fences. Reverting a binary does not revert external
references. Do not remove enforcement, reset an ack, infer a new generation
from an empty table or replay tasks based on the report. An older binary
can remain excluded while unaffected owners are assessed independently.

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

## Offline metadata check

[namespace-dlq-readiness.py](../../evals/scripts/namespace-dlq-readiness.py)
reads one JSON object from standard input and writes one JSON report to
standard output. It has no database client, network calls, queue mutations
or replay mode. Supply metadata only. The
[consistent example](../../evals/scripts/testdata/namespace-dlq/consistent.json)
is hypothetical. The [refill example](../../evals/scripts/testdata/namespace-dlq/refill.json)
models an ack of 1 and two hidden rows with incomplete rollout evidence.

| Evidence | Meaning |
| --- | --- |
| `quiescent`, `writers_complete`, `references_complete` | Confirm a frozen observation and exhaustive lists, including in-flight operations. |
| `writers` | Map each of `go`, `rust`, `rollback` and any additional owners to `enforced` for shared allocation, `fenced` for excluded writers or `bypass` for unprotected writers. Pinned Go alone cannot attest enforcement. |
| `committed_ids_verified` | Confirm every participating writer exposes the actual committed ID and withholds it on abort. |
| `participants_complete`, `participants` | Inventory `issue`, `read`, `merge`, `purge`, `drain`, `restore`, `rollback` and any additional paths. Mark each `coordinated` for generation-aware handling or `fenced` for proven exclusion. Any unprotected path blocks its role. |
| `invalidation_atomic`, `generation_restore_verified` | Confirm the generation changes with the mutation, survives recovery and cannot regress behind previously issued references. |
| `legacy_references_fenced` | Confirm old raw tokens and numeric bounds cannot reach a destructive path or be relabeled with the current generation. |
| `commit_ordered`, `counter_durable`, `restore_floor_verified` | Confirm publication ordering, survival of drains and reconciliation across restore or rollback. |
| `guarded_deletes`, `unbounded_purge_disabled` | Confirm destructive paths cannot skip an unapplied prefix or advance the ack without a finite bound. |
| `ack`, `max_stored`, `max_issued` | Signed 64-bit progress, highest present ID and historical maximum issued ID. Use -1 only for known absence. A drained queue does not prove absence of earlier IDs. |
| `next_id`, `hidden_count` | Proposed first ID must exceed zero and every known floor. Any rows at or below the ack block the check. |
| `cursors`, `purge_bounds` | Arrays of outstanding decoded integer IDs. Every outstanding reference blocks cutover, including low IDs. Zero or negative purge requests and the signed maximum are unbounded. Empty arrays assert retirement only with complete evidence. |

All flags require explicit JSON booleans. Omit or use null for unknown
evidence. The report keeps `indeterminate` findings even alongside known
`blockers`. Exit 1 means blocked, 2 means indeterminate without a known
blocker and 0 means consistent supplied evidence. Duplicate JSON keys
invalidate the input. Every result carries `replay_authorized: false`.
The checker cannot authenticate assertions, discover omitted owners or
verify a live snapshot. A consistent report grants no operational approval.

[Focused Actions 53022911863](https://github.com/auenkr/temporal-rs/actions/runs/53022911863)
passed on `bc6c6e42c`. The [isolated fixture suite](../../evals/scripts/testdata/namespace-dlq/check.py)
checks stdin, report fields and exit codes, including each missing or null
field, writer bypass, unknown rollback, stale references, unbounded purge,
contradictory metadata, exhausted IDs and malformed input. This run used
only offline fixtures. Production behavior and the rollout decision above
remain unchanged.

### Frozen PostgreSQL windows

The [18 saved summaries](../../evals/scripts/testdata/namespace-dlq/53021322015.txt)
are the `Admin dlq-… unchanged=true` portions of the log from
[job 164175054693](https://github.com/auenkr/temporal-rs/actions/runs/53021322015/job/164175054693)
at `51d513ed1`. These are six refill cases observed by three successive
Frontend owners each. They preserve the diagnostic and stored IDs. Raw
queue payloads and metadata blobs are absent. The original fixture checked
those bytes before reporting each summary.

The offline fixture requires all owner positions exactly once. It derives
`ack`, `max_stored` and `hidden_count` from the reported ack and stored IDs,
then checks the diagnostic bounds, counts and visible total before passing
only those three fields to the checker.

| Frozen observation | Windows | Result |
| --- | ---: | --- |
| Go-first merge or either purge, ack 1, IDs 0 and 1 hidden | 15 | Blocked with incomplete evidence |
| Rust-first merge, ack -1, all three IDs visible | 3 | Indeterminate |

A listener identity cannot establish writer coverage or rollback fencing.
The highest remaining ID does not establish the historical maximum or next
allocation. A successful stale-cursor probe establishes behavior for that
token only. It cannot enumerate retained references or prove that all old
purge requests expired. An unchanged sample cannot certify quiescence,
commit ordering, restore safety or future delete guards. All these fields
remain indeterminate even when hidden rows already block the check.

Keep destructive administration gated in both groups. Preserve evidence
for reconciliation of hidden rows and obtain independent writer, allocation
and reference records before reassessment. No window authorizes replay.

[Offline Actions run 53023198699](https://github.com/auenkr/temporal-rs/actions/runs/53023198699)
passed at `6edfcbc56` with 15 blocked and three indeterminate. Every
report denied replay and listed every omitted field as indeterminate.
The job used the saved summaries without opening a queue.

### Minimum durable writer evidence

For each database and queue identity, retain the following across drains,
restarts, failover and downgrade. These are evidence requirements for the
existing checker inputs. The checker does not independently collect them.

1. **Writer coverage** — A versioned inventory of every enqueue path,
   binary and rollback target, with the interval in which each could write.
   Bind each to the same allocator or an effective fence, including direct
   inserts, old connections and restore tools. A current configuration
   snapshot cannot exclude an earlier interval of bypass.
2. **Durable history** — Retain the initial floor and its provenance, then
   a nondecreasing allocation record tied to commits and the actual stored
   IDs. Preserve evidence of issued reservations, even after deletion, if
   those IDs could escape before commit. Distinguish aborted private
   reservations from externally issued references. Record any mismatch
   between a proposed, reported and stored ID.
3. **Ordering and recovery** — Establish that later IDs cannot become
   visible before earlier pending inserts. Preserve the enforcement version,
   commit boundary and recovery position with the floor. After restore,
   account for IDs observed beyond the backup before resuming. A counter
   value by itself cannot establish uninterrupted enforcement.
4. **Separate reference evidence** — Retain evidence of retirement or
   fencing for all cursors, purge bounds and pending administration across
   cutover. Writer evidence alone cannot establish this. Keep unknowns
   indeterminate and known outstanding references blocked.

The [fixture-only allocator](../../evals/scripts/testdata/namespace-dlq/writer_test.go)
uses a new SQLite file under Go's test directory. It accepts no connection
settings. The new writer is an explicit SQL insert from the counter.
Legacy and rollback writes use the pinned Go persistence API. The fixture
models binary rollback by reopening that API after a drain. It tests a
transactional counter and an AFTER INSERT trigger for queue type -1 only.
The counter starts from a known history of IDs 0 and 1, independent of
the now empty table. This setup is intentionally limited to serialized
operations. It cannot establish concurrent commit order, safe restoration,
production trigger viability or Rust server behavior.

[Focused Actions run 53023686060](https://github.com/auenkr/temporal-rs/actions/runs/53023686060)
passed both jobs at `eb7ac60d4`. After a private aborted insert, the
fixture writer committed 2 and Go committed 3. Go read both payloads in
order. After draining and reopening, Go stored 4 under enforcement and
the old bound 1 preserved that row. After another drain and removal of
the fixture trigger, the same Go writer stored 0 while the counter still
said 4. The earlier cursor after 0 skipped that row and range deletion
through 1 removed it. Go returned 1 from EnqueueMessageToDLQ for all
three empty-queue writes whose stored IDs were 0, 4 and 0 respectively.
The API return value alone cannot attest the durable floor.

The separate offline cases used cursor 0 and bound 1 with next ID 5.
Both were blocked. A bypassing rollback writer blocked the check and
unknown rollback enforcement remained indeterminate. The frozen results
remained 15 blocked and three indeterminate. None of these observations
authorize replay or close the production rollout gate.

### Concurrent SQLite allocation and rollback

The follow-up to `642df105b` adds a fixture-only commit log to the
[disposable writer test](../../evals/scripts/testdata/namespace-dlq/writer_test.go).
Its sequence is independent of the message ID. Each successful write in
the concurrent burst commits one row. SQLite serializes the writers, so
the sequence records their publication order without relying on callback
timing or sorting by the ID being tested.

- A held private transaction forces pinned Go's default immediate transaction
  to encounter a lock. After rollback, both the Go and direct SQL paths
  encounter an injected statement failure after the trigger has updated
  the floor and inserted the log row. Neither failure may publish a row,
  consume an ID or leave a log entry.
- A barrier releases 12 pinned Go calls and 12 direct SQL calls on two
  independent connections. Only this burst uses a five-second SQLite busy
  timeout. Each connection serializes its callers. The barrier does not
  guarantee alternating owners or simultaneous database execution.
- Close all connections and reopen. Compare every label and ID from the
  committed sequence against pinned Go reads with page size five. Drain
  the burst and switch back to the default Go writer. Check the old cursor
  and finite purge bound again with enforcement retained and removed.

[Focused Actions 53024303138](https://github.com/auenkr/temporal-rs/actions/runs/53024303138)
passed both jobs at `9bece1c8a`. The earlier 53024194329 stopped at
import formatting before executing the writer test. The controlled conflict
and both injected failures left the floor at 4. All 24 burst labels appeared
once in commit order at IDs 5 through 28 and matched the reopened pages.
All 12 Go calls committed before the 12 direct SQL calls in this particular
burst. Only the held transaction proves overlap at the database lock.

Rollback Go reported 1 but stored 29. Its old bound 1 removed nothing and
its old cursor after 0 returned the new row. Removing enforcement recycled
ID 0 despite the recorded floor of 29. The same token silently skipped it
and the same deletion bound removed it. **Pinned Go accepted both stale
references.** The separate offline checker blocked each against the modeled
post-burst metadata with next ID 30. No service rejection, crash recovery
or replay authorization is implied. The prototype uses no live queue and
makes no production schema or configuration changes.

### Controlled Rust-first and Go-first SQLite commits

The follow-up to `976132e0a` uses the actual Rust persistence
[queue writer](../../rust/evals/dlq_writer.rs) and pinned Go queue in
the [temporary SQLite fixture](../../evals/scripts/testdata/namespace-dlq/writer_test.go).
Actions builds the helper as a temporary example. It requires an existing
fixture file under the Go test's temporary directory. The allocator and
commit log remain fixture-only.

The original barrier burst still compares Go with a direct SQL writer.
The added phases deliberately wait for one write to finish before starting
the next. Each phase starts empty and alternates six commits. Before the
third commit, both implementations must reject an injected trigger error
and leave the floor unchanged. The fixture checks the log at every expected
ID and compares a complete Go read with every ordered label. Rust also
reads back its last payload. Both database handles close before a rollback
Go writer refills the queue. This tests controlled order and clean reopen.
It does not measure who wins a free Go/Rust race or a crash during commit.

[Focused Actions 53024836841](https://github.com/auenkr/temporal-rs/actions/runs/53024836841)
passed both jobs at `cf03b19bf`. Rust-first committed 30–35, Go-first
36–41, with all four injected failures excluded. Rust reported 0 for
stored ID 30 and Go reported 1 for stored ID 36. After reopen, Go reported
1 for stored ID 42. Bound 1 preserved that row. Removing the trigger
recycled 0 despite floor 42. The stale cursor skipped it and the old purge
bound deleted it. The offline checker blocked each modeled reference.
The free burst again committed all 12 Go writes before the 12 direct SQL
writes. No production change, rollout approval or replay authorization.

### Free Go and Rust scheduling on SQLite

From `c7cb607ee`, the [Go harness](../../evals/scripts/testdata/namespace-dlq/writer_test.go)
starts a warmed [Rust process](../../rust/evals/dlq_writer.rs) for each
of eight trials on the same temporary database. Each process uses its
own persistence implementation and connection. Both attempt 12 labeled
enqueues after a single start signal. Trials 0–3 have no added pauses.
Trials 4–7 independently request a one-millisecond pause after each call.
Timer granularity can differ. Neither writer waits for a turn or observes
the other writer's progress. Each trial has a 30-second context deadline.

An overlap pair means a Go and Rust enqueue call had intersecting wall
clock intervals on the same runner. A switch means adjacent committed
rows in the transaction log came from different languages. One switch
means two contiguous batches. Overlapping calls can queue behind a single
SQLite writer. Neither timing nor a switch proves simultaneous writes
inside SQLite. The test requires observed overlap across the suite without
requiring any particular first owner or switch count.

After each trial, a pinned Go read must match every journal entry in
commit order, each distinct label exactly once and the next 24 consecutive
IDs. Check the floor before draining. After all trials close both clients,
reopen, inject a failed insert on each path and verify the next rollback
write. This is a clean reopen with simulated statement failures, separate
from crash recovery or deployment readiness.

[Focused Actions run 53025575536](https://github.com/auenkr/temporal-rs/actions/runs/53025575536)
passed both jobs at `8d570eeee`. The eight trials committed 192 distinct
labels at IDs 43–234 without gaps, duplicates or order mismatches.

| Trial | Independent pauses | Overlap pairs | Writer switches | Final floor |
| --- | --- | ---: | ---: | ---: |
| 0 | No | 12 | 1 | 66 |
| 1 | No | 12 | 1 | 90 |
| 2 | No | 12 | 1 | 114 |
| 3 | No | 12 | 1 | 138 |
| 4 | Yes | 13 | 23 | 162 |
| 5 | Yes | 14 | 23 | 186 |
| 6 | Yes | 13 | 14 | 210 |
| 7 | Yes | 14 | 19 | 234 |

Go committed first in all eight trials. All unpaced trials committed
12 Go rows followed by 12 Rust rows despite overlapping calls. All paced
trials interleaved, with exact alternation in trials 4 and 5. Free Rust-first
ordering remains unobserved. The earlier controlled result is separate.

Both post-reopen failure injections were rejected. Rollback Go reported 1
and stored 235. Bound 1 preserved the row. Removing enforcement recycled 0
with the floor still at 235. The old cursor skipped it and the old purge
bound deleted it. The offline checker blocked each reference at modeled
next ID 236. No production changes or replay authorization.

### PostgreSQL mixed writers and rollback

From `2c2b445ec`, the [PostgreSQL fixture](../../evals/scripts/testdata/namespace-dlq/postgres_test.go)
targets only an Actions PostgreSQL 17.5 service on loopback port 55432.
It creates a fresh table matching the pinned queue columns and primary
key before starting writers. The test-only BEFORE INSERT trigger for type
-1 serializes allocation by updating one counter row, then records the
assigned ID and label before completing the insert. This row lock lasts
until transaction end. The journal sequence orders allocations under
that lock. Sequence gaps after failures are allowed. The counter and
journal rows themselves must roll back with the insert.

The test drains two pinned Go messages, retains the cursor after ID 0
and seeds the counter at the known historical maximum 1. Both clients
encounter an injected exception after the journal insert. A controlled
Rust then Go pair must store 2 and 3. The eight subsequent trials reuse
the SQLite experiment's two-process timing and label checks with separate
PostgreSQL connections. The old cursor and purge bound are negative
controls confined to disposable data. The test exercises persistence
methods directly with opaque labels and a single queue type. It does not
exercise namespace task application, concurrent administration, recovery
from a backup, permissions on a deployed database or cluster failover.

[Initial PostgreSQL run 53026426581](https://github.com/auenkr/temporal-rs/actions/runs/53026426581)
passed at `4f97ed9e6`. All eight bursts had 12 overlapping call pairs
but just one writer switch each. Go committed all 12 rows before Rust
in every burst. The 192 distinct labels matched IDs 4–195. Rust reported
0 for stored ID 2 in the controlled pair. After reopen, pinned Go reported
1 for stored ID 196. Removing enforcement recycled 0 while the counter
remained 196. These timings alone cannot prove database lock contention.

[Contention run 53027193181](https://github.com/auenkr/temporal-rs/actions/runs/53027193181)
passed at `8c596503f`. Across the same eight free trials, Go again
committed first each time. Switch counts were 1, 1, 15, 1 unpaced
and 5, 11, 5, 9 paced. All 192 ordered IDs and labels matched.
In a separate controlled case, a third transaction held the floor.
The test waited for Rust first and then Go in the PostgreSQL blocking
chain via `pg_blocking_pids`. Both INSERTs waited with zero visible rows.
Rolling back the holder released them. Rust committed 196 and Go 197.
Rust returned 0. This Rust-first result used forced arrival order.

After reopening, Go reported 1 and stored 198. The old bound 1 spared
that row. Removing the trigger let Go store 0 despite floor 198. The old
token skipped it and the old bound deleted it. **Storage ordering held
with enforcement, but full pinned Go compatibility remains unresolved.**
Neither writer reliably returns the assigned ID under rewriting. Keep
the rollout gate closed pending reliable stored-ID reporting, durable
enforcement through rollback and retirement of old references. No live
queues, production migrations or replay authorization were involved.

### PostgreSQL committed ID reporting

From `ff3fb7211`, the disposable [Go adapter](../../evals/scripts/testdata/namespace-dlq/postgres_test.go)
and [Rust adapter](../../rust/evals/dlq_writer.rs) each propose ID 0
to the fixture's BEFORE INSERT trigger. Both use
`INSERT … RETURNING message_id` to obtain the resulting row ID in that
same transaction. The adapter exposes it only after successful COMMIT.
Using a later MAX query could report a competing writer's ID. Looking up
the payload would be ambiguous for identical deliveries.

The adapters are direct database/sql and SQLx probes. They require the
fixture allocator. Pinned Go's existing queue and Rust's normal queue
still compute their own return values. A trigger cannot change those
client calculations. In particular, the pinned Go empty-queue return
value can differ from the inserted ID even without a trigger. Reverting
to an older writer can therefore break reporting while the database
continues to allocate correctly. Removing the allocator additionally
loses protection against reuse.

A deferred constraint trigger raises an error at commit after the insert
returned a candidate ID. The fixture checks that neither adapter publishes
an ID and the counter, queue and committed rows remain unchanged. This
covers a known transaction abort. A lost commit response has an unknown
outcome and requires separate durable reconciliation. No automatic retry
or replay follows from an absent response.

The cursor comparison uses the pinned Go reader independently of the
adapter replies. It obtains a fresh page token from the first stored row,
checks the second page, and retains the token across drain and downgrade.
Even a correct committed ID contains no generation or proof that earlier
tasks were applied.

[Focused Actions 53027701696](https://github.com/auenkr/temporal-rs/actions/runs/53027701696)
passed at `d3db39bd4`. Normal Rust reported 0 for stored ID 196.
Both deferred failures withheld IDs. The adapted Rust and Go writers
returned 198 and 199 respectively, exactly matching both pinned Go pages.
After reopen, legacy Go reported 1 for stored ID 200. The retained token
after 198 still returned 200 and bound 1 spared it. Removing enforcement
recycled ID 0. Both the token after 198 and the original token after 0
skipped that row. A fresh read found it and the old purge bound removed
it. The offline checker blocked both modeled reference types. Correct
reporting by participating writers leaves the mixed-version rollout gate
closed. No production schema, queue implementation or default changed.

### Generation-bound handles and legacy bypass

From `18320b3f3`, the [generation fixture](../../evals/scripts/testdata/namespace-dlq/generation_test.go)
runs after allocator enforcement is removed in the disposable PostgreSQL
test. Each fill writes Go, Rust, Go at IDs 0, 1, 2 with distinct labels.
This separates validation from allocation. No production route consumes
the test handles.

For a single queue, the fixture records a random 16-byte handle with the
current generation, purpose and either the pinned Go page token or a
listed finite purge bound. The caller cannot supply a replacement lower
or upper bound. Issuance and validation lock the generation row. Reads
delegate to pinned Go on a separate connection while that lock is held.
The fixture's coordinated purge checks the bound, deletes the listed
prefix and advances the generation in one transaction. A rolled-back
purge restores both rows and generation. A committed one invalidates
earlier references, even if part of the queue remains. The fixture does
not implement Admin ack handling or execute namespace tasks.

**Rollout limit** — The lock protects only cooperating participants.
Every operation that can recycle IDs must invalidate references atomically
or be fenced, including rollback writers, old administrators, repairs and
restores. Bare IDs and eight-byte tokens lack evidence of their issuance
generation. Never attach the current generation to a supplied legacy
reference. A deployment would need queue and cluster scoping, durable
generation state that cannot regress on restore, coordinated issuance
and validation, and a compatible client protocol or a mandatory gateway.
A legacy reader cannot consume the new handle directly. Keep legacy
access fenced through downgrade or stop before reusing IDs.

[Focused Actions 53028606640](https://github.com/auenkr/temporal-rs/actions/runs/53028606640)
passed at `61a8962f7`. Before and after coordinated drain the Go tokens
were byte-identical. After refill the guard rejected both old handles,
two raw references and two wrong-purpose handles. All three new rows
remained. A fresh page returned 1 and 2. Pinned Go rejected the 16-byte
handle directly. A fresh guarded purge left 2 and invalidated both handles.

The negative control issued handles, then drained through unmodified Go
without advancing the generation and refilled again. The guard accepted
the now obsolete page and returned replacement rows 1 and 2. It also
accepted the obsolete bound in a transaction deliberately rolled back.
A direct legacy read skipped 0 and the old numeric purge deleted new rows
0 and 1. This confirms the blocker even with durable handles if any owner
can bypass invalidation. No rollout approval or replay authorization.

### Offline cutover and downgrade verification

[Focused Actions 53029409398](https://github.com/auenkr/temporal-rs/actions/runs/53029409398)
passed at `83856bac1`. Only the offline fixture job ran. The database job
was skipped. The suite retained 15 blocked and three indeterminate frozen
windows. Removing all six new fields from an otherwise consistent report
produced six indeterminate findings. Prior reports need fresh evidence.

For either role map, `legacy` means direct unprotected legacy access and
`bypass` means a known gap. Both block. A version name by itself establishes
neither protection nor bypass. Use null when unknown. Allocation enforcement
cannot stand in for generation coordination. An enforced rollback writer
with a legacy administration path still blocked. A known bypass and missing
restore evidence appeared together in separate report fields. No outcome
authorizes replay or certifies production readiness.
