# Passive cleanup bounds for acknowledged FIFO tasks

**Neither pinned Go nor Rust guarantees physical removal within a fixed
time on an idle normal SQL queue.** A task can stay below a durable
acknowledgement indefinitely without being selected by the next reader.
Track delivery, persisted progress and row deletion separately.

Source review at `1d3374cca91017075f98427a5e0c7173e13bc1ce`, Go
`6f1263af4e13f70502187053004d4680d582e043`. Scope is the ordinary
priority FIFO path exercised by the [child crash controls](history-child-crash-cleanup.md).

## Why the clocks do not supply a deadline

1. In Go `service/matching/pri_task_reader.go`, completing a backlog
   task calls `ackTaskLocked` then `maybeGCLocked`. Rust
   `temporal-matching/src/backlog/fifo_reader.rs` calls `ack_in_memory`
   then `maybe_delete`. A positive gap from the last deleted level
   must reach the batch threshold (100 by default) or the deletion
   interval must have elapsed (15 seconds by default). A reader starts
   with its deletion clock set to now. A timer does not revisit this
   decision just because 15 seconds pass. A synchronous match need
   not complete a stored task.
2. A drained reader can subsequently advance over an empty ID range.
   Go `setReadLevelAfterGap` and Rust `skip_to` update progress without
   scheduling another deletion. The ordinary metadata sync interval
   is about one minute with jitter. Go `pri_backlog_manager.go` and Rust
   `backlog.rs` sync state, not task rows. A stored level of 100000
   does not mean 100000 tasks were explicitly acknowledged.
3. The five-minute default idle setting is a liveness threshold.
   Go `physical_task_queue_manager.go` calls backlog `Stop` on unload.
   Rust `physical_queue.rs` calls `backlog.stop()`. The final metadata
   save is best effort, subject to initialization and ownership.
   Neither ordinary stop path runs a final task deletion. The separate
   `FinalGC` and `final_deletion` calls apply to finishing a draining
   backlog during a storage migration. A normal queue has no automatic
   persistence TTL in Go `common/tqid/task_queue_id.go`.
4. Go `service/matching/db.go` and Rust `backlog/db.rs` restore the
   subqueue metadata on takeover, including the legacy default-subqueue
   acknowledgement when needed. The new lease's upper read limit covers
   the previous allocation block. Both FIFO constructors initialize the
   read and acknowledgement levels from the stored acknowledgement.
   Their first possible query starts at read level plus one. For stored
   level 100000, row 1 is outside the scan. Even an empty reload that
   advances the level again does not call the deletion decision. The
   Go stop comment about later reload handling GC is not a promise to
   delete on startup. A later eligible task completion can do so.
   This reasoning requires a successful checkpoint. An abrupt loss
   before persistence can cause a reread.

## Separate Worker scavenging path

Go `service/worker/scanner/scanner.go` starts the task queue scanner
for SQL when enabled (default true). Its workflow schedule in
`workflow.go` is every 12 hours. The handler reads the first batch
(up to 16 tasks) and stops if even one lacks a positive, elapsed expiry.
It does not use the Matching acknowledgement to establish expiration.
The 48-hour grace period concerns idle queue metadata after tasks are
gone. It does not force deletion of an unexpired task. Rust
`temporal-worker/src/scanner/taskqueue.rs` has the same batch condition.
At the reviewed revision Rust server wiring in
`services/worker/scanner_target.rs` additionally requires explicit
scanner evaluation opt-in and an approved disposable SQL store. The
child controls used Go Worker.

Go Matching `matching_engine.go` and Rust `dispatch.rs` derive task
expiry from a nonzero schedule-to-start duration. Normal non-speculative
workflow tasks use the workflow run timeout. No timeout is possible
when both child execution and run limits are unset. Parent termination
does not itself set a queued task's expiry. An unexpired or non-expiring
row can therefore survive a scan. The retained controls did not record
the actual expiry field, so they cannot establish scanner eligibility
for those individual rows.

## Evidence and decision

- [52474123654](https://github.com/auenkr/temporal-rs/actions/runs/52474123654)
  and [52478307148](https://github.com/auenkr/temporal-rs/actions/runs/52478307148)
  retain their 110-second cleanup failures.
- [52482356078](https://github.com/auenkr/temporal-rs/actions/runs/52482356078)
  failed on both receivers under the same ordering. Both explicitly
  acknowledged task 1 at level 1 without deletion, then stored 100000.
  All 111 samples on each receiver still contained the original row.
- [52501333329](https://github.com/auenkr/temporal-rs/actions/runs/52501333329)
  reproduced both passive failures. Only the subsequent intervention
  passed. A second durable FIFO task on that same physical partition
  produced an explicit acknowledgement at 100001 with deletion active.
  Both rows were absent at the first post-completion sample.

These runs measured neither the default idle unload nor a scanner cycle.
The source paths above admit a counterexample without further traffic
or an eligible expiry batch. A longer finite wait cannot prove a general
bound. No new Actions run, runtime change, configuration tuning or
strict verdict change was needed.
