# Admin DLQ positive paths and namespace ID reuse

`t3/frontend-admin-dlq`, tested SHA `2ddd478cd0906adece393b6f1ebe75710dada9ca`, passed GitHub Actions `52006699062`, job `160799247372`. Selector: `namespace-smoke.yml` with `global_restore=true remote_namespace=true`. Base `6581338df`, Go pin `6f1263af4e13f70502187053004d4680d582e043`. Only the active Frontend changes. The peer, History, Matching and Worker remain Go. The fixture requires Actions loopback PostgreSQL and disposable `global_active`. Never run it against retained data.

`admin-trace` contains wire completions and before/after listener proofs. The normal Go, Rust and returning Go phases each recorded the same 71 Admin method/status completions on 127.0.0.1:7233. Across the local and remote selectors 50/52 names paired and 37/52 had OK, up from 29. The eight new required successes are:

- `GetDLQReplicationMessages`: each of six real stream rounds supplied the acknowledged terminal task ID, run and event version. The response had to contain that task and the exact termination event, not an empty OK.
- `MergeDLQMessages` and `PurgeDLQMessages`: three duplicate namespace updates at IDs 0,1,2. Merge through 1 left only 2; purge through 2 emptied the queue. Go persisted ack 1 then 1 (its SQL DLQ update expects version zero); Rust persisted -1 then 2. Metadata is restored only between isolated cases.
- `GetDLQTasks`, `MergeDLQTasks`, `PurgeDLQTasks`, `DescribeDLQJob`, `CancelDLQJob`: unique timer queues, future tasks, real system workflow tokens. Purge removed three of five with zero timers inserted; merge removed four of five in two batches and inserted four timers. Remaining IDs, blobs and EOF were checked. A running one-at-a-time merge was terminated; all three reported Failed with six processed and 294 left in this run. Progress is timing-dependent, not an exact parity target. Closed-job cancellation returned false.

Earlier runs `52004927771` and `52005824336` passed the eight RPCs and then the stronger timer and ack checks respectively. `52004817914` was superseded before completion. The first nonempty Queue V2 response carries a cursor even on the last populated page; follow it to an empty page.

## Visibility incompatibility

Six additional listener windows used fresh Frontend processes. The first owner merged IDs 0 and 1 to empty, then the pinned Go persistence writer refilled the same namespace DLQ with three marked updates. Each owner called `GetDLQMessages` and the harness compared returned protobufs to a direct persistence read starting at -1. No cleanup or ack changes occurred between swaps. The fixture verified every replacement before removing test rows and restoring initial metadata between orders.

| Owner sequence | Stored at every read | Ack | IDs returned at every read |
| --- | --- | --- | --- |
| Go → Rust → Go | 0,1,2 | 1 | 2 only |
| Rust → Go → Rust | 0,1,2 | -1 | 0,1,2 |

The merger determines visibility, not the reader. Two rows were hidden, not deleted, after Go merge. A Rust takeover does not recover them. Rust merge intentionally deletes only unchanged applied rows without advancing the ack, preserving visibility for both readers. These are passing regression checks for a known incompatibility, not evidence of identical durable behavior.

No safe Frontend-only fix covers unmodified Go writers and readers. SQL allocates from the highest remaining row and starts at zero when empty. Matching Go's merge ack hides refills. Ignoring or silently resetting a persisted ack would change the meaning of saved bounds, permit replay, and cannot fix Go-only intervals. Keep the Rust safeguard. A general solution needs coordinated allocation and cursor semantics across writers and readers; even a monotonic allocator alone cannot repair stale page tokens or an unbounded purge. See [M8 ID reuse investigation](m8-namespace-replication.md#id-reuse-investigation) and [M3 Worker handoffs](m3-namespace-dlq-reuse.md). No production change, schema migration or automatic recovery was introduced. This run covers sequential Frontend replacement, not concurrent administration, Worker replacement or non-PostgreSQL stores.

## All-Go control and read-only detection

`t3/frontend-dlq-go-control` at `70b0d91aaa0d01ea4fc856e99d12cf3fe4bc1598` passed Actions `52007838744`, job `160802938390`, with the same selector and pin. Each of six independent cases used three fresh verified listeners, the same active PostgreSQL namespace queue throughout, and Go services other than the indicated Frontend. The all-Go cases used only Go Frontends from the initial write through the last read. The harness called pinned Go `NamespaceReplicationQueue.PublishToDLQ` directly, not a simulated SQL insert or a Worker failure. Its write observation reported IDs 0,1 before drain and 0,1,2 for each marked refill. The first owner drained through ID 1 before refill. No manually assigned IDs, cursor reset, cleanup or corrective write occurred between drain, refill and the three reads. Fixture cleanup between cases is destructive and confined to Actions.

| First operation | Three successive Frontends | Ack | Returned IDs on each read | Hidden IDs |
| --- | --- | --- | --- | --- |
| Merge | Go → Go → Go | 1 | 2 | 0,1 |
| Purge | Go → Go → Go | 1 | 2 | 0,1 |
| Merge | Go → Rust → Go | 1 | 2 | 0,1 |
| Purge | Go → Rust → Go | 1 | 2 | 0,1 |
| Merge | Rust → Go → Rust | -1 | 0,1,2 | none |
| Purge | Rust → Go → Rust | 1 | 2 | 0,1 |

This is a pinned Go behavior independent of swapping. Only the Rust-first merge avoided it, starting with no prior ack. Do not claim transparent namespace DLQ refill support after Go merge or either purge, including an all-Go deployment. Switching binaries does not recover hidden rows. Queue V2 uses a different cursor; this finding is not about History DLQ jobs.

`evals/scripts/namespace-dlq-visibility.sql` is a single PostgreSQL SELECT for the pinned JSON metadata format, separate from the destructive harness. Use a read-only role against the correct cluster's primary persistence database, not visibility. It reports metadata version, namespace ack, physical count, count at or below ack and the first/last such IDs without returning task payloads. No result means missing metadata, not a clean queue. All 18 checks compared metadata version, bytes, encoding, row IDs, encodings and payload bytes against the original refill snapshot; all were unchanged. The diagnostic returned `1|1|3|2|0|1` for hidden refills and `0|-1|3|0||` for the visible refill.

The query detects rows excluded by a normal fresh listing at one snapshot. It cannot prove ID reuse by itself: generation is absent, and a bound can exceed the highest allocated ID. Proving reuse here required the writer observations, empty queue check and new payload markers. Zero hidden rows does not rule out earlier loss. If hidden rows exist, pause destructive administration, retain a consistent snapshot and correlate with enqueue and application records before any recovery decision. Do not automatically reset the ack, replay rows or reuse saved purge bounds. No runtime behavior or schema changes are part of this follow-up.

## Refill cursors across Frontend replacement

Candidate `3eec569c5` from `b48b96bcf`, Go `6f1263af4`. In
`go/common/persistence/sql/queue.go`, ReadMessagesFromDLQ formats a
malformed cursor with Go's `%v`. Rust SQL used debug formatting, returning
`invalid next page token [0, 17, 255]` instead of
`invalid next page token [0 17 255]`. Both reject nonempty tokens whose
length differs from eight. The change preserves Internal and matches the
decimal byte separators. It leaves valid little-endian cursors unchanged.

The disposable PostgreSQL fixture in `evals/cmd/evals/admin_dlq_positive.go`
checks the exact malformed-token status on every owner, retries the listing
and compares it with the physical refill. The first owner reads one task.
The next two independently resume its cursor. With ack 1 the first task is
ID 2 and the continuation must be empty. With ack -1 the first task is ID 0
and the continuation must contain the exact payloads for IDs 1 and 2.
Each window still compares row and metadata bytes against the original
snapshot. The trace requires two successful reads and one Internal per
window in addition to the initial drain where applicable.

The saved cursor is issued **after** refill. This does not establish that
a pre-drain cursor identifies a later generation. The namespace DLQ
rollout blocker remains open. Advancing Rust's merge ack to mimic Go
would hide recycled IDs, and dropping a stored ack would expose tasks
without evidence that replay is safe. No allocator, merge, purge, schema
or recovery behavior changed.

[Focused Actions run 53019593767](https://github.com/auenkr/temporal-rs/actions/runs/53019593767)
passed job 164169219440 on the candidate with the two selectors above.
All 18 listener windows matched the error and read checks, including
12 resumptions across replacement processes. All snapshots stayed
unchanged. Only the three Rust-first merge windows exposed all three
rows. The other 15 still exposed only ID 2. The pre-fix punctuation
difference was established by source inspection. This run exercised
pinned Go and the corrected Rust build.

## Pre-drain cursor and read-only refill reconciliation

From `0a6a53ce8`, fixture `51d513ed1` uses the same disposable Actions
PostgreSQL guard, three owner sequences and two drain operations. It takes
a real one-item Admin page ending at ID 0 **before** draining IDs 0 and 1.
The Go writer then inserts marked payloads at 0, 1 and 2. Each listener
reads with the pre-drain token and independently starts a fresh listing.

### Why a Frontend-only repair is unsafe

Pinned Go `6f1263af4` in `go/common/persistence/sql/queue.go` allocates
from the last row or starts at zero on an empty queue. ReadMessagesFromDLQ
replaces the lower bound with the decoded token. The eight bytes in
`go/common/persistence/sql/common.go` encode only a signed ID. Rust SQL
in `rust/crates/temporal-persistence/src/sql/queue.rs` uses the same bounds.
An old cursor after ID 0 and a current one after ID 0 are indistinguishable.
Continuing can skip a new task. Restarting every page can repeat tasks.
Clamping to the ack still hides refills. Changing Rust alone cannot change
what the all-Go interval writes or reads.

### Safe scope and rollout constraints

- Under a quiescent fixture, use the stored ack to partition the inventory.
  Read the hidden prefix `(-1, ack]` one task per page through pinned Go
  persistence, including the terminal empty page. Append the fresh Admin
  listing above the ack. Compare the ordered result without deduplication to
  the full physical read, including IDs and complete task protobufs. Check
  metadata and payload bytes again after each listener. The direct prefix
  read is confined to the eval. No new service route or mutation is needed.
- Treat this as an inventory of rows still present. A physical row does
  not establish whether its effect was already applied. The fixture controls
  writers and administrators. Before/after byte equality alone cannot prove
  a consistent multi-page snapshot under concurrent writes.
- Keep destructive administration gated where drains and refills can
  overlap or recycled IDs are possible. Discard old bounds and cursors
  across drains. A fresh listing alone cannot clear the gate. Preserve a
  consistent snapshot and correlate hidden rows with enqueue and application
  records before any operator decision. Never automatically reset the ack
  or feed the combined inventory into merge or replay.
- Transparent mixed-owner rollout still requires coordinated writer identity
  allocation and cursor invalidation across every participant, plus handling
  for existing hidden rows and unbounded purge acks. See the
  [allocator and anchor counterexamples](m8-namespace-replication.md#id-reuse-investigation).
  Rust's guarded merge, production schema and pinned Go remain unchanged.

[Focused run 53021322015](https://github.com/auenkr/temporal-rs/actions/runs/53021322015)
passed job 164175054693 on `51d513ed1`. All 18 verified listener windows
reported `stale=1,2 inventory=0,1,2`. The stale cursor skipped new ID 0
every time and exposed ID 1 even where the fresh listing showed only 2.
The read-only inventory had no gaps or duplicates in all 18 comparisons,
including the 15 windows with ack 1. All snapshot checks passed. This
establishes complete accounting for this frozen refill only. The public
API alone still misses rows and no replay safety claim follows.
