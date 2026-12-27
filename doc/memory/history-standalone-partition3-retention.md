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
