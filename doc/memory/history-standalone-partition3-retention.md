# Partition 3 after a lost standalone acknowledgement

The failed SQL checkpoint preceded Matching replacement. The Go label named the intended receiver. Rust Matching still owned the queue. No second public poll, completion or receiver startup happened for that case. The stored copies were the two expected deliveries, with no third enqueue or change of key or bytes observed.

## Three default-routing observations

| Actions run and activity run ID | Matching at pickup | History change | Partition 3 evidence |
| --- | --- | --- | --- |
| [52188256641 job 161381656621](https://github.com/auenkr/temporal-rs/actions/runs/52188256641/job/161381656621) `01a2b9de-abc3-7720-8a7d-16145c75ca12` | Rust | Go to Rust | Priority range hash 2506423489, IDs 1 and 2 before pickup and both still present at the started checkpoint. |
| [52188974243](https://github.com/auenkr/temporal-rs/actions/runs/52188974243) `6cb361b1-cf8f-4b35-82b0-3cebbdfb2cef` | Go | Rust to Go | Priority range hash 3460321450, IDs 1 and 2 before pickup. Both started and completed partition probes returned empty OK. No subsequent SQL count. |
| [52183440366](https://github.com/auenkr/temporal-rs/actions/runs/52183440366) `89c23a53-0a08-42b6-9e99-6c8783825c0f` | Go | Rust to Go | Priority range hash 4023130454, IDs 1 and 2 before pickup, only ID 2 at started, zero at completion and recheck. |

The first and third runs use the two 16-second intervals and sequential public polls. The middle run at `4a8f9b13c` captured the physical partition names once before pickup and checked delivery at each observed entry point. Its audit proves one start and completion. The probes cannot establish deletion. The third run at `b59a9e83a` is the closer SQL control, though it differs in History direction and queue identity. The Rust restart lane of `52188256641` also removed ID 1 first when both copies landed on the root partition. The later Rust-origin pass in `52189528635` used separate partitions for each pair.

## What can keep both rows visible

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` in `go/service/matching/pri_task_reader.go` calls `ackTaskLocked` followed by `maybeGCLocked`. Rust `69422dd88` in `rust/crates/temporal-matching/src/backlog/fifo_reader.rs` calls `ack_in_memory` followed by `maybe_delete`. Both mark individual IDs and advance the acknowledgement level only through the acknowledged prefix of outstanding tasks. Both initialize the deletion clock when the reader starts. Below the batch threshold, a positive gap requires more than 15 seconds since initialization or the last deletion start and no ongoing deletion. An elapsed interval alone does not schedule a new check. Shutdown cleanup is separate.

With IDs 1 and 2 outstanding and initial level zero, acknowledging 2 first leaves level zero and both rows visible. Acknowledging 1 first permits level one. Go `doGCAt` deletes below `ackLevel + 1`. Rust `backlog/db.rs` passes `level.next()` to `complete_tasks_less_than`, and `fair_level.rs` increments the ID by one. At level one both bounds therefore preserve ID 2. Neither implementation uses partition number in that decision.

This is a possible explanation for the observed count. The failed trace identifies the logical token and both stored keys but lacks the acknowledged physical ID, reader initialization time, acknowledgement level and deletion result. It cannot distinguish an out-of-order acknowledgement from a skipped or unsuccessful deletion. The evidence establishes a missed SQL checkpoint, with no basis to infer a second worker delivery or change service behavior. A future distinct diagnostic should correlate those reader fields with the same queue and poll before changing cleanup policy. Keep the exact counts, default routing, sequential public polls and original time bounds.

## Reader evidence from the targeted diagnostic

[Actions 52190994928](https://github.com/auenkr/temporal-rs/actions/runs/52190994928) passed at `7065c47d65fb5a476c4d5dde621d1df7fc915e10` with pinned Go `6f1263af4e13f70502187053004d4680d582e043`. Both controls switched History from Go to Rust under the lost-success barrier and kept their original Matching process alive across the two sequential public polls. This isolates the reader that owned the failed checkpoint. No direct partition polls or routing overrides were used. Each natural draw used new databases and a new queue. Sampling stopped at the first pair sharing a physical SQL key prefix, with a cap of 16 per implementation. Row-count failures on any draw remain job failures even when trace collection continues.

| Matching and job | Activity run | Shared queue | First acknowledgement | Second acknowledgement |
| --- | --- | --- | --- | --- |
| [Go 161390432829](https://github.com/auenkr/temporal-rs/actions/runs/52190994928/job/161390432829) | `01a2b9f8-ba66-783a-b907-f236a745c505` | Draw 4, partition 2 | ID 1, watermark 1, age 23250 ms | ID 2, watermark 2, age 16101 ms |
| [Rust 161390433333](https://github.com/auenkr/temporal-rs/actions/runs/52190994928/job/161390433333) | `01a2b9f9-a363-795c-93e1-3298228f1d57` | Draw 1, partition 3 | ID 1, watermark 1, age 23412 ms | ID 2, watermark 2, age 16092 ms |

Age measures time since reader creation or the last deletion launch. Both shared queues recorded successful forwarding of ID 1 as the only acknowledgement during the first pickup window. Neither had a deletion already running. Each prefix advanced by one. Deletion below 2 affected one row without error. Only ID 2 remained immediately after pickup and at the 16-second recheck. During the second window, both readers recorded successful forwarding of ID 2 and deletion below 3 affected one row without error. Zero rows remained at completion and final recheck. The public second poll returned no token. The original token completed with the exact result and the audit recorded one start and one completion. The three split Go draws also passed.

The physical ID is correlated by queue, reader outcome and the sole acknowledgement before poll two. The public token itself identifies the logical activity. Forwarding success for the second copy does not imply worker delivery. Only runner-local sources receive the logging hooks. The trace adds an immediate SQL read and log I/O, which may affect timing. This Rust partition 3 sample rules out unconditional retention on that partition. It did not reproduce the earlier failure or establish the historical acknowledgement order. No production cleanup change follows from these observations.

M2 exposes this diagnostic through the manual `history-standalone-ack-order.yml`
workflow. The existing replacement workflow remains separate. The results
above apply to the source revision.

## Deterministic ID 2 first comparison

[Actions 52193256878, job 161397711208](https://github.com/auenkr/temporal-rs/actions/runs/52193256878/job/161397711208) passed at `2b8ca3f8a460656b995a930d53b00a1582d78e2e` against Go `6f1263af4e13f70502187053004d4680d582e043`. The disposable unit tests load synthetic IDs 1 and 2 into a fresh priority reader with watermark zero. Go backdates the last GC timestamp by 16 seconds. Rust advances paused Tokio time by 16 seconds. Both use the existing default deletion threshold and real reader acknowledgement and deletion methods with the matching package's in-memory test store. The workflow requires four identical trace lines after each implementation checks its own expected values.

| Acknowledgement | IDs passed | Watermark | Unacknowledged | Deletion started | Rows after deletion settles |
| --- | --- | --- | --- | --- | --- |
| 2 | 0 | 0 | 1 | No | 2 |
| 2 again | 0 | 0 | 1 | No | 2 |
| 1 | 2 | 2 | 0 | Yes | 0 |
| 2 after removal | 0 | 2 | 0 | No | 0 |

ID 2 first is sufficient to retain both rows on both readers even when the interval has elapsed. Repeating that acknowledgement cannot close the gap. Acknowledging ID 1 advances the entire prefix and allows a single deletion. A later duplicate does not launch a second deletion. This comparison covers reader state and in-memory persistence only. It bypasses worker delivery, routing, forwarding, SQL and the rest of the completion path. It does not establish that ID 2 was first in job `161381656621`. No production code or configuration changed.

## Can one default worker poll acknowledge ID 2 first?

**Yes, the source permits it.** A child partition can have ID 1 waiting at the root while a worker takes ID 2 locally. This requires only one public poll. The retained failure has no read-partition or physical completion trace to establish which path ran. The following paths refer to Rust at `69422dd88` under `rust/crates/temporal-matching/src/` unless otherwise stated, and the pinned Go submodule at `6f1263af4e13f70502187053004d4680d582e043`.

### What the failed trace establishes

[Job 161381656621](https://github.com/auenkr/temporal-rs/actions/runs/52188256641/job/161381656621) recorded the original add at 23:38:27.718 UTC on December 27, 2026. SQL showed only ID 1 before the History stop and again while the replacement was blocked. Replay at 23:38:34.573 added ID 2 to the same priority queue on partition 3. The fixture verified the public attempt-one pickup and started state before finding both original rows at 23:39:06.732. Both `rpc-queue` markers describe adds. Neither identifies a worker read. The workflow stopped before poll two. The History transfer ID 1048588 and visibility task ID 1048589 are separate from Matching IDs 1 and 2.

### Where ordering can change

1. **Assignment and loading.** `backlog/writer.rs` assigns successive IDs from its lease. `temporal-persistence/src/sql/task.rs` orders priority reads by task ID. The writer can also deliver consecutive creations directly through `FifoReader::on_created`. `process_tasks` skips entries already acknowledged or outstanding. `backlog/feeder.rs::add_all` offers each batch in order. Neither path requires ID 1 to finish before loading ID 2.
2. **Selection.** `matcher_data.rs` orders eligible entries by effective priority, fair level and sequence. For equal-priority local FIFO copies at pass zero, ID 1 precedes ID 2 while both are available. `match_all` removes the selected entry before handing it to a worker or internal forwarder. The reader still tracks the removed ID until completion. Selection order within one matcher therefore cannot establish completion order across two matchers.
3. **A reachable split.** `Matcher::start` starts one task forwarder per child by default. With no recent worker poll, `MatcherData::allow_forwarding` permits forwarding. The child can select ID 1 for that forwarder before replay. With the default fanout of 20, partition 3's parent is the root. `forwarder.rs::forward_info` carries the database-backlog source. At an otherwise empty root, `Matcher::offer` can wait for a poll through `enqueue_task_and_wait`. The default backlog forwarding timeout is 60 seconds, longer than the roughly 23 seconds from first acceptance to the first pickup window. This is an upper bound, not a measurement of the failed RPC. The sole task forwarder can remain occupied while ID 2 waits locally. Pinned Go `service/matching/pri_matcher.go` explicitly allows local backlog matching during a pending forward.
4. **One public poll.** Go Frontend's `client/matching/client_gen.go` uses `PickReadPartition` for the normal activity poll. `loadbalancer.go` can choose partition 3 through a least-loaded tie or weighted selection. In Rust `Matcher::poll_here`, the worker enters the selected matcher. A waiting local task precedes the low-priority parent poll-forwarding entry. With ID 1 already away and ID 2 eligible, the worker can take ID 2. `dispatch.rs` finishes a successful start and `backlog/feeder.rs::complete` acknowledges that physical entry. The pending forward of ID 1 does not need to finish first. Conversely, a poll reaching the root can consume ID 1 first.
5. **Cleanup.** ID 2 first leaves ID 1 at the head of the outstanding map. The watermark remains zero and the deletion gap is zero even after the interval elapses. If ID 1 remains outstanding through the checkpoint, both SQL rows survive. A later ID 1 acknowledgement can advance past both. The public token carries the logical component and attempt, so it cannot choose between these explanations.

### Evidence boundary

[The traced Rust partition 3 case](https://github.com/auenkr/temporal-rs/actions/runs/52190994928/job/161390433333) actually recorded forwarded ID 1 then forwarded ID 2. It establishes forwarding on this path. [The synthetic comparison](https://github.com/auenkr/temporal-rs/actions/runs/52193256878/job/161397711208) establishes the cleanup consequence of reversing those acknowledgements. Neither observed a local ID 2 pickup during a pending ID 1 forward. The failed case lacks those events and the deletion result. The hypothesis is feasible, remains unconfirmed for that run, and gives no basis to change FIFO ordering or relax the SQL gate. This assessment used retained logs and source only.

## Restart with a hole in the acknowledged prefix

[Actions 52194921590, job 161403028718](https://github.com/auenkr/temporal-rs/actions/runs/52194921590/job/161403028718) passed at `116837e5506abb5580b07dc801f3d53b0c4942fb` against pinned Go `6f1263af4e13f70502187053004d4680d582e043`. Both tests used the regular backlog manager's spool, completion, stop and lease acquisition paths. Each fresh manager reused its implementation's in-memory test store. The tests checked persisted queue and subqueue acknowledgement levels, physical row count and the exact task IDs captured by each owner. All four Go and Rust trace lines matched.

| Checkpoint | Lease | Stored watermark | Stored rows |
| --- | --- | --- | --- |
| First owner finishes ID 2 and stops | 1 | 0 | 2 |
| Replacement reloads IDs 1 and 2 | 2 | 0 | 2 |
| Replacement finishes ID 1 and syncs metadata | 2 | 1 | 2 |
| Replacement finishes replayed ID 2, waits for cleanup and stops | 2 | 100000 | 0 |

The contiguous prefix survives restart. The first owner's separate in-memory acknowledgement of ID 2 does not. Without restart, finishing ID 1 in the preceding synthetic test advanced through both IDs. Here it advanced only through ID 1. A queue reader can therefore encounter a previously acknowledged physical task again after ownership changes. This observation alone says nothing about a second public worker token.

Both new readers scanned through the end of the previous 100000-ID allocation before the test acknowledged either replay. With both IDs complete, the drained reader could safely advance over the unused range to 100000. Only two tasks existed. The tests set the deletion interval to one hour to isolate the batch threshold. The final watermark gap exceeded the default threshold of 100 and both rows disappeared before the replacement stopped. No explicit final GC was invoked.

Scope is graceful backlog-manager replacement within each implementation. No service process, SQL backend, cross-language lease handoff, crash, public poll or routing override was involved. The unit test does not determine the acknowledgement order in the original partition 3 incident.

## PostgreSQL handoff across languages with ID 2 acknowledged first

[Actions 52196016021, job 161406538089](https://github.com/auenkr/temporal-rs/actions/runs/52196016021/job/161406538089) passed at `780353759ae4bd91ea75c45b8e20680666883281` with pinned Go `6f1263af4e13f70502187053004d4680d582e043`. `TestPostgresFIFOGap` used the backlog interoperability harness on disposable PostgreSQL with the Go schema. A separate Go persistence manager read the queue and subqueue metadata and the priority task rows. The workflow compared six checkpoints for fresh Go to Rust and Rust to Go queues. Both traces matched.

| Checkpoint | Lease | Stored queue and subqueue watermark | Physical IDs |
| --- | --- | --- | --- |
| Two sequential synthetic writes | 1 | 0 | 1, 2 |
| First owner finishes only ID 2 and stops | 1 | 0 | 1, 2 |
| Other implementation loads both IDs | 2 | 0 | 1, 2 |
| Replacement finishes ID 1 | 2 | 1 | 1, 2 |
| Replacement finishes ID 2 | 2 | 100000 | None |
| Replacement stops | 2 | 100000 | None |

The collector checked that only ID 1 remained locally after the first completion of ID 2. Both replacement readers loaded IDs 1 and 2 in order and scanned the previous lease through 100000 before finishing either task. Both replayed protobufs matched the original PostgreSQL records. Acknowledging ID 1 alone advanced the persisted prefix to 1. Acknowledging the replayed ID 2 let the reader advance across the unused tail of the allocation. Both rows were gone before the replacement stopped. No forced deletion or metadata writes were used. The existing interop harness syncs acknowledgements every 200 ms and uses the regular deletion settings.

Scope is a graceful handoff of a classic workflow backlog with a collecting test host. The test explicitly selects ID 2 first. It does not measure the likelihood of that selection, public delivery, standalone activity behavior, abrupt process loss or the cause of the earlier partition 3 incident. No production code, routing changes or public polls were involved.

### Abrupt PostgreSQL FIFO handoff after finishing ID 2

[Actions 52197186527, job 161410293376](https://github.com/auenkr/temporal-rs/actions/runs/52197186527/job/161410293376) passed on `161a609aa74ca8ef59f25d7a208387ca0a42ce8a` with pinned Go `6f1263af4e13f70502187053004d4680d582e043`. The crash branch selects only `TestPostgresFIFOCrashGap`. The parent recorded both original PostgreSQL protobufs before allowing the first owner to finish ID 2. Each isolated test owner verified only ID 1 remained locally with ack 0. The parent confirmed SIGKILL via the owner's OS wait status before checking SQL or starting the replacement. Neither first owner ran Stop.

Go → Rust and Rust → Go matched at all six checkpoints above, replacing the first stop with process death. Lease 1 retained both rows and both watermarks at 0. Lease 2 loaded both original tasks in order. Finishing ID 1 moved both watermarks to 1 with two rows still present. Finishing ID 2 advanced through the unused range to 100000 and cleared both rows before replacement shutdown. The final read agreed. A local out-of-order finish did not survive as a durable skip in either direction.

This covers one controlled crash point per direction on the synthetic classic workflow backlog. PostgreSQL and the test parent stayed alive. No public polling, service process termination, production changes or inference about the partition 3 incident.

On M2 the manual PostgreSQL FIFO gap workflow defaults to graceful handoff. Enable `crash` for the isolated SIGKILL cases only. The cited runs cover the source branches.

### Abrupt handoff after PostgreSQL persists acknowledgement 1

[Actions 52198276389, job 161413861149](https://github.com/auenkr/temporal-rs/actions/runs/52198276389/job/161413861149) passed `TestPostgresFIFOConfirmedPrefix` on `ae39df6e74aee79bebbcd3f2fd74f02c9a09d581` with Go pinned to `6f1263af4e13f70502187053004d4680d582e043`. Go → Rust and Rust → Go matched Go → Go and Rust → Rust at all six SQL checkpoints. Each case used a fresh synthetic classic workflow queue.

The first owner loaded IDs 1 and 2, finished only 1 and held 2. The parent observed both queue and subqueue watermarks advance from 0 to 1 under lease 1 with both original rows intact before sending SIGKILL. OS wait status confirmed each exit. A separate read after death still showed watermark 1 and both rows. The replacement took lease 2 and scanned through 100000 with exactly `[2]` pending. Its returned ID 2 protobuf matched the original. Finishing it advanced both watermarks to 100000 and removed both rows before Stop. The final read agreed.

Two retained SQL rows can therefore coexist with one pending task at this boundary. This single run per pair covers isolated backlog owners with PostgreSQL still running. It does not establish public poll behavior or explain the partition 3 incident.

On M2, select `confirmed_prefix` for the four persisted acknowledgement cases. It takes precedence over `crash`. The original defaults are unchanged.
