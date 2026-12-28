# Historical direct History capture map at 2c81a2736

Strict checker `52165116389`, artifact `17998385588`, measured `2c81a273651494dd7502a1cd0855d59d26ea4e08`: 59 paired successes, 19 unobserved and `InvokeStateMachineMethod` rejection-only. The table maps those 19 to separate historical fixtures, not extra credit for that SHA. See `history-direct-window-audit.md` for the historical ledger and listener boundaries.

| Methods | Existing fixture / historical run | Historical scope |
| --- | --- | --- |
| DeleteExecution, DeleteWorkflowVisibilityRecord, ForceDeleteWorkflowExecution | history_delete / 52051239582 | Three direct unary calls with primary and visibility SQL controls. |
| RecordChildExecutionCompleted, VerifyChildExecutionCompletionRecorded | history_record_child / 52118161089; history_verify_child / 52068719585 | Reuse the pre-swap parent/child state and verify completion. |
| PauseWorkflowExecution, UnpauseWorkflowExecution, ResetWorkflowExecution, RespondWorkflowTaskFailed | history_workflow_pause, history_direct_reset, history_wft_failure / 52119143684 | Port the direct probes from their tested revision, not public Frontend calls. |
| IsActivityTaskValid | history_activity_validity / 52124667974 | Coordinate with M1’s PEERS eager work before adding direct coverage. |
| StartNexusOperation, CancelNexusOperation | NexusDirect / 52051269715 | Start has a positive path. Cancel has only documented rejection evidence; do not infer OK. |
| CompleteNexusOperation, CompleteNexusOperationChasm | nexus_completion / 51658568818; nexus_backoff / 52076550221 | Keep the appropriate token and CHASM configuration per fixture. |
| ImportWorkflowExecution, ReplicateEventsV2 | TestHistoryImport / 52108874902 | Dedicated global namespace and owner changes; do not count the import matrix as HANDOFF. |
| ReplicateWorkflowState, ReapplyEvents | history_replicate_state / 52051239555; history_direct_reapply / 52068719587 | Require compatible replication setup and isolated state. |
| StreamWorkflowReplicationMessages | native_stream / 52051278316 | Outside unary instrumentation. A stream opening alone does not prove delivery. |

## Verified deletion capture

HANDOFF `52169296374` and unchanged checker discovery `52173094023` (job `161332587165`) passed at `f7c1267a09049ee3e7254a8f53e5ff392268fb07`. `DeleteExecution` and `DeleteWorkflowVisibilityRecord` each paired on success and rejection. `ForceDeleteWorkflowExecution` paired on success.

The default HANDOFF probe keeps the listener-scoped encoder, verifies visibility removal without primary deletion, removes an independent closed execution and checks the first remains, then force-deletes the first without warnings. The dedicated scenario retains its typed, open-run and retry cases.

HANDOFF alone: **51 paired successes, 26 unobserved, two rejection-only** (`InvokeStateMachineMethod`, `SyncActivity`). PEERS and SYNC were missing at this SHA. This is not an updated three-window total.

The [integrated inventory at 212820d07](history-seven-routes-212820d07.md#strict-historyservice-inventory) supersedes this planning list. That revision includes the deletion probe inside the default listener window. The 19 entries describe the earlier revision only.
