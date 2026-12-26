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
