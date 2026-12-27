# HistoryService coverage audit at 68ee3ba3c

Tool: `evals/history-coverage/` (branch `audit/history-coverage-68ee3ba3c`). Workflow: `.github/workflows/history-coverage-audit.yml`, runs on the branch and on dispatch. It runs on Actions only and reads artifacts named in `evals/history-coverage/sources.csv`. Pinned Go `6f1263af4e13f70502187053004d4680d582e043`.

## Evidence (run IDs on `auenkr/temporal-rs`)

- Direct harness, all-Go control and Rust History: runs 52051242246 (`history-baseline`, `history-dlq`), 52051252090 (`history-baseline`), 52051255070 (`history-baseline`, `history-dlq`). Artifact `evals`.
- Direct poll trace: run 52051239534, artifact `history-time`, `history-peers/*/direct.jsonl`.
- Frontend and matching peer traces: run 52051239534 (`writes/history-peers`, `history-peers`), and run 52051266755 (`history-peers`, twelve evals scenarios, 508 Go and 415 Rust rows).
- Controls: each run's `baseline.json`, `rust_history.json`, `dlq_*.json`, `go.json`, `rust.json`. Every control is `passed` at the pinned commit. The all-Go control has all four services `impl=go`. Rust-side controls have only `history` as `rust`.
- Excluded: runs 52051258352 and 52051261814 trace `SchedulerService` (chasm), not HistoryService. Runs 52051239543 and 52051290072 are log-only.
- Runs 52051246071, 52051239555, 52051239582, 52051239063 and 52051239547 have no artifacts.

## Result (audit run 52060967399, success, 6 unit checks pass)

Categories across 79 RPCs: 20 exact paired success and rejection in a direct source (`covered`), 2 paired success and rejection from peer only (P2), 16 success only (P1), 1 rejection only (P1), 38 untested (P0 with production Go callers), 2 divergent (P0).

Untested with production Go callers (P0, 38): TerminateWorkflowExecution, CompleteNexusOperationChasm, RefreshWorkflowTasks, CancelNexusOperation, ForceDeleteWorkflowExecution, ImportWorkflowExecution, PauseActivity, ResetActivity, SignalWithStartWorkflowExecution, StartNexusOperation, UnpauseActivity, UpdateActivityOptions, CompleteNexusOperation, DeleteExecution, DeleteWorkflowVisibilityRecord, GetWorkflowExecutionHistoryReverse, GetWorkflowExecutionRawHistoryV2, IsActivityTaskValid, IsWorkflowTaskValid, PauseWorkflowExecution, ReapplyEvents, RecordActivityTaskHeartbeat, RecordChildExecutionCompleted, RemoveSignalMutableState, ResetStickyTaskQueue, ResetWorkflowExecution, RespondActivityTaskCanceled, RespondActivityTaskFailed, RespondWorkflowTaskFailed, ScheduleWorkflowTask, StreamWorkflowReplicationMessages, UnbindSession, UnpauseWorkflowExecution, UpdateWorkflowExecutionOptions, VerifyChildExecutionCompletionRecorded, VerifyFirstWorkflowTaskScheduled, ReplicateEventsV2, ReplicateWorkflowState.

Divergent (P0, peer trace 52051266755 only, single occurrences in `queue_executors`):
- `UpdateWorkflowExecution`: Go returns `Unknown "workflow update was aborted by closing workflow"`. Rust returns `Unknown "workflow execution already completed"` and `Unknown "workflow update was aborted"`.
- `RespondWorkflowTaskCompleted`: Go returns `Unknown "workflow execution not found for workflow ID <uuid> and run ID <uuid>"`. Rust returns only `Unknown "Workflow task not found."`, which Go also returns.
These may be close-race timing. They are not proven parity bugs until a deterministic repro exists.

Label flags: `StartWorkflowExecution` shows Rust starting `temporal-sys-history-scanner` and `temporal-sys-tq-scanner` in the `history_time_write` window where Go did not (the writes trace shows 6 Rust starts vs 4 Go). Count-only flags: `GetWorkflowExecutionHistory`, `RecordActivityTaskStarted`, `RecordWorkflowTaskStarted`.

Success observed in only one config or source: `SyncActivity` success is only in `direct-baseline-252090`. `GetReplicationStatus` success is only in the DLQ config. `GetReplicationMessages` success is only in the DLQ config, and baseline returns the disabled error (`Unavailable`).

## Learnings

- `history-baseline.py`'s `rust_handler` column reads `override` for all 79 RPCs in both inventories. It is not informative. The Rust handler implements all 79: 41 explicit `async fn` and 38 entries in the `workflow_methods!` macro list (`rust/crates/temporal-history/src/handler.rs`).
- A direct-harness `unobserved` does not mean untested. `RecordWorkflowTaskStarted` and `RespondWorkflowTaskCompleted` have frontend or matching peer rows in run 52051239534 but no direct rows.
- Error text embeds per-run workflow and run UUIDs. Normalize them before comparing, or the report flags false divergences (the first audit run did this for `DescribeWorkflowExecution`).
- Compare distinct labels, not label Counters. A count difference otherwise reads as a label mismatch.
- `runner.temp` is not valid at job-level `env`. Set paths inside steps.
- The Go pin and the source trees must be checked against the pinned commit in the workflow (`git diff --quiet <pin> HEAD -- go rust`), or evidence and source can drift apart.

## Limits

- `UNTESTED` means no structured row in these artifacts. Other evals runs at this commit may exercise these RPCs through logs only, which this audit does not read.
- Matching a rejection code is not branch coverage. `covered` means the listed codes were observed.
- Callers are a static approximation. They count non-test Go files under `go/` (skipping `api`, `proto`, mock, `gen`, and `vendor`) that call a History client receiver. `client/history` uses any `.Method(` call.
- Counts differ between Go and Rust in the same scenario (for example 508 vs 415 peer rows). This is recorded, not explained.
