# Workflow poll cancellation during global failover

On December 26, 2026, global run `51910127572` at `25fcb5cbe38f5e7b98119656d57d3eec3a5107b7` failed in plain History job `160493255742` during version 2 routing after the Rust Frontend swap. M6's failed-job rerun `160519275932` passed. The original evidence is in artifact `17899991003` (`namespace-frontend-logs-history`).

## Timeline in UTC

For namespace `promote-7c7b0340-7539-456b-8c12-96896956153b` and queue `smoke-8c65df92-5e0e-4297-be3a-db2839b2edba`, the gateways observed standby by 07:36:11.820. In `standby-peers.log`, Go Matching loaded the root and child 1 at .835 and .837. At 07:36:12.309–.311 it stopped child 1 and the root for `NamespaceStateChange`. The root loaded again at .313. Line 375 at .314 records a rollback on an already completed SQL transaction in `priTaskWriter.initState` → `renewLeaseWithRetry` → `RenewLease` → `takeOverTaskQueueLocked` → `UpdateTaskQueue`. The root stopped for `InitError` at .315.

At .316 `standby-rust.log` line 44 records `UpdateTaskQueue: lockTaskQueue: context canceled` from Matching. Frontend shutdown followed at .318. The logged 64.52114611s timeout measures the deadline relative to call start. The chronology places the failure well inside the 65-second poll budget.

## Interpretation

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` unloads partitions asynchronously on namespace changes (`service/matching/matching_engine.go`, lines 449–477). The writer renews its lease with `backlogMgr.tqCtx` (`pri_task_writer.go`, line 210). The physical queue creates that context from a background context and cancels it on stop (`physical_task_queue_manager.go`, lines 143 and 281). Queue shutdown can therefore interrupt lease acquisition independently of the caller. The stack and timing support this explanation, though the rollback lacks a correlation ID tying it to a particular poll or queue generation.

Go `service/frontend/workflow_handler.go` lines 1170–1199 and 7185 check local context cancellation before suppressing the poll error. Rust `rust/crates/temporal-frontend/src/workflow_handler/polls.rs` lines 241–297 handles local poll termination separately and propagates a Matching error when the caller is live. `evals/cmd/evals/workflow_smoke.go` repolls empty responses but exits on an RPC error. The evidence supports retaining both handlers' error behavior.

## Focused comparison

Actions `51918674759`, job `160520519257`, at `0fca66035738642cb672782594f4f50494d7d8d8` passed 3/3 Go and 3/3 Rust trials. Dispatch `client-interop.yml` on the test branch to run `poll-cancel`. The Go test overlay in `evals/testdata/frontend/poll_cancel_test.go` and Rust `matching_canceled_with_live_caller` inject the observed Matching cancellation with a 65-second caller deadline. Both handlers returned the original gRPC cancellation code and message without sending `CancelOutstandingPoll`. This isolates error propagation using mock Matching. It does not reproduce the SQL race or cover simultaneous caller cancellation. No Frontend parity defect was observed and no production code changed.
