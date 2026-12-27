# HistoryService handler dispatch at 68ee3ba3c (corrected inventory)

Source: Actions run `52068874876` (branch `audit/handler-dispatch-68ee3ba3c`, artifact `handler-dispatch`). Tool: `evals/history-coverage/handler_dispatch.py`, unit checks in `test_handler_dispatch.py`. Every fact below comes from that run. No local analysis.

## The 41/38 claim: verified

- `rust/crates/temporal-history/src/handler.rs` implements all 79 RPCs. 41 are explicit `async fn` in the `HistoryService for HistoryHandler` impl. 38 are entries in the `workflow_methods!` invocation.
- The macro body forwards every entry through `api.$method(input)` (checked in the CI run as `macro_generic_forwarding_verified: true`).
- The counts are asserted in the run: `claim_matches: true`, `rpc_count: 79`.

## Runtime mapping (workflow API = `WorkflowApi`, a concrete type returned by `engine.workflows()`)

The tool follows each handler's `api.<method>(` call, or the chained `ok_or_else(...)?.<method>(` call, into the `impl WorkflowApi` blocks. It splits unsupported markers into direct (unconditional at the body's depth) and conditional (nested under a branch). The `workflow engine not configured` guard is excluded because it is a wiring check.

Macro entries (38): 26 `implemented` with no unsupported marker. 12 `implemented-conditional-unsupported`: each has a `Error::NotPorted` branch under a request condition. No macro entry is unconditionally unsupported, and no default body is used.

Explicit entries (41): 11 `implemented` (including `SyncActivity`, reached through the chained call). 2 `implemented-conditional-unsupported`: `RespondWorkflowTaskCompleted` (pagination branch) and `ReplicateWorkflowState` (failover branch, and a missing snapshot replication client). 28 `handler-local` (no workflow API call, no unsupported marker found by the tool).

Conditional NotPorted list, with the branch condition from the run:
- RecordWorkflowTaskStarted, RecordActivityTaskStarted: versioned or limited dispatch and activity poll.
- IsActivityTaskValid: `!req.component_ref.is_empty()`.
- VerifyFirstWorkflowTaskScheduled, VerifyChildExecutionCompletionRecorded: resend from another cluster.
- DescribeMutableState, SyncWorkflowState, GenerateLastHistoryReplicationTasks, RebuildMutableState: archetype or chasm node conditions.
- RefreshWorkflowTasks: `archetype_id` is neither 0 nor the workflow archetype.
- ReapplyEvents: event other than `WorkflowExecutionSignaled`.
- ImportWorkflowExecution: global namespace disabled, or incompatible import prefix.

## Corrections to the earlier inventory

1. The producer's `rust_handler` column reads `override` for all 79. The true split is 41 explicit and 38 macro.
2. The first mapping counted conditional branches as unsupported (`api-unsupported` 12). That was wrong. The 12 are conditional, and none is unconditionally unsupported.
3. `SyncActivity` was reported as handler-local. It calls `engine.workflows()...sync_activity(...)` through a chained call, so it is implemented.
4. `CancelNexusOperation` is genuinely unsupported. The CI dump shows the body validates the service and operation, then always returns `Status::unknown("handler error (NOT_IMPLEMENTED): not implemented")`. The tool files it under handler-local because the marker sits inside an async closure, and that was not handled by the classifier. This is a manual correction, with the CI dump as evidence.

## Limits

- `handler-local` means no workflow API call and no marker. It does not prove the handler's logic works. Checks such as `StartNexusOperation`, `CompleteNexusOperation` and the DLQ handlers are not verified beyond that.
- Conditional markers depend on request fields or runtime wiring. Whether a given request reaches one needs a request-level probe.
- The classifier does not model closures. `CancelNexusOperation` was missed for this reason.
