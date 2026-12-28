# Combined direct History HANDOFF on M2 lost-ack

The isolated run used `d8558c22893520e22583e1f419bf2b47f7d91756` from `wip/m6-handoff-combined` on `75321e829`. This single evaluation commit includes the common capture prerequisites, unchanged discovery checker through `2c81a2736` and all default HANDOFF probes listed in `2477148a9`. No Rust or Go server changes. M2's existing remote registry guard, health checks, listener checks, task-token error handling and timing remain intact. Do not also apply the component patches. The seven supplemental methods are separate.

On descendants of `66f170f15`, preserve `historyVerifyChild` delegating to `historyChildFixture` in `evals/internal/scenarios/history_verify_child.go`. Inside the latter guard the stdout encoder with `!handoff`, then keep `race != nil` and `historyRecordChildName` branches before normal handoff processing. M2's standalone validity fixture is separate from `history_baseline_validity.go`. Recheck the final integration SHA independently.

Actions `52176833271` (job `161344752793`, artifact `18003901346`) passed first attempt with `scenario=history_handoff iterations=1 history_trace=false history=rust frontend=go matching=go worker=go` against all Go at `6f1263af4e13f70502187053004d4680d582e043`. Default traced 61 methods and enabled legacy DLQ traced 16. The following 12 were observed only in default.

- Success plus exact errors for RespondWorkflowTaskFailed, IsActivityTaskValid, ResetWorkflowExecution, RecordChildExecutionCompleted, VerifyChildExecutionCompletionRecorded, DeleteWorkflowVisibilityRecord, DeleteExecution, PauseWorkflowExecution, UnpauseWorkflowExecution and StartNexusOperation.
- Success for ForceDeleteWorkflowExecution.
- Exact rejections only for CancelNexusOperation, including the synchronous target's NOT_IMPLEMENTED response.

Discovery `52179019107` (artifact `18002199468`) passed with `discover=true` and the full tested revision. The paired HANDOFF union has 59 successful, 17 unobserved and three rejection-only methods among 79. The three are CancelNexusOperation, InvokeStateMachineMethod and SyncActivity. Enabled SYNC and PEERS were absent. No three-window total follows from this run, and the earlier 59 at `2c81a2736` measured different windows. No other service suites were dispatched.

The seven-routes branch already includes these probes. It retains the
child race wrapper, expanded Nexus checks and supplemental reapply capture.
See the [three-window inventory](history-seven-routes-212820d07.md#strict-historyservice-inventory)
for the separate result at `212820d07`. Do not add the HANDOFF counts above
to that result.
