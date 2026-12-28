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
