# HistoryService behavioral evidence at 64a6a9a5f

Target `64a6a9a5f4fb12905d08aefbf0eeaee50f753b0f`, Go `6f1263af4e13f70502187053004d4680d582e043`. [Actions audit 52115800828](https://github.com/auenkr/temporal-rs/actions/runs/52115800828/job/161149020575) used the isolated runner branch `wip/m5-inventory-runner` at `d3004da14`. The runner checked out the target and compared the 79 pinned service.proto names (78 unary, one bidirectional stream) with handler.rs after normalizing Rust snake case. All have overrides, 41 explicit and 38 macro-generated. No inherited defaults. The behavioral totals below combine historical runs, with each method counted once. They do not establish full parity or a 79-method rerun on the target.

| Strongest evidence | Distinct methods | Scope |
| --- | ---: | --- |
| Paired OK and at least one matching error | 38 | Errors may come from separate configurations, including disabled replication |
| Paired OK without a matched error in this sample | 14 | Structured trace evidence only |
| Additional direct fixture successes | 19 | Named assertions in successful paired jobs, including handoffs and stream replay |
| Additional forwarded successes | 4 | Go Frontend operation and observed effects, without isolated History success rows |
| Paired rejections only | 3 | No independently attributed OK in this tally |
| No paired evidence found | 1 | IsActivityTaskValid |

That gives **52** successes from exact structured rows, **71** including named direct fixtures and **75** including indirect successes. Of the four remaining methods, three have paired rejection evidence. Only `ImportWorkflowExecution` and `ReplicateEventsV2` are credited here with direct successes from the frozen revision itself, via the four passing import combinations in 52108874902. That fixture sends imported batches to passive History on 8234 and verifies the resulting run. Other frozen checks include archival 52108874877, demotion 52108874908, readiness 52108875037 and scheduler reuse 52108908130. None supplies a full HistoryService inventory. SchedulerService and CHASM NexusOperationService methods do not count.

## Evidence rules

The audit reads the validated direct and peer inventories and intersects paired JSON records by exact HistoryService name, corresponding file, scenario and caller where available, code and message, requiring loopback History peers. It does not compare response payloads generically or require identical counts. Paired trace means the signatures appear in both lanes. In handoffs each lane may also include Go phases. Check the phase and fixture assertions before using an individual row as proof of a Rust write. An OK and a matching error do not exclude other unmatched results. Prior UpdateWorkflowExecution and RespondWorkflowTaskCompleted close-race differences remain outside this equality claim.

Core inventories at 68ee3ba3c contribute 40 distinct OKs. Artifact 17953635461 has 24 default plus three additional enabled DLQ methods. Artifact 17953412838 adds SyncActivity. Artifact 17954240104 adds 12 of 14 peer successes. Later trace sources include retest 17959919971, raw V2 17960338183, options 17957458980, reverse 17958374483 and Nexus 17953776564. The audit log lists all downloaded artifacts. The fixture and forwarding groups use an explicitly reviewed run-to-method mapping, not automatic inference from a green workflow name. Some older runs have no retained trace artifact. Use the named tests and evidence in history-wave2.md, history-integration-checks.md, history-import.md, history-activity-verified-integration.md, chasm.md and history.md. For forwarded operations see pause.go, reset.go and history_heartbeat_replacement.go. The latter exercises an explicit task failure and checks the replacement attempt.

## Priorities

1. Exercise `IsActivityTaskValid` directly on both owners. Go Matching uses it in task_validation.go. The frozen Rust engine.rs explicitly rejects nonempty component_ref as unported. Cover workflow-backed and standalone tasks separately, including stale stamps, started and closed tasks, failover and lease loss. Also capture the first successful `RecordChildExecutionCompleted` at the receiving peer. The existing child fixture verifies the natural transfer and one durable lifecycle but its explicit replay calls only prove rejections.
2. Check replication recovery before expanding success claims. The frozen receiver rejects isolated lanes and unsupported task kinds. Import and backfill still guard divergent continuations and changed resend branches. Preserve the original owner race and early retry observations in history-sync.md and history-wave2.md. Prove which transfer or retry timer dispatched the task before changing dispatch timing.
3. Add direct success and rejection traces for the four forwarded methods and payload checks for success-only rows. Recheck the 19 fixture mappings on a common revision. Keep `InvokeStateMachineMethod` (unregistered executor) and `CancelNexusOperation` (unsupported handler) separate. Pinned Go also rejected the tested requests. No positive contract was established for either. CHASM cancellation cannot fill that gap.

## Method ledger

Each row gives method, evidence class, representative success run and representative matched error run. For error-only rows the run appears in both evidence columns and supplies no success. A dash means no qualifying row in that column. Run numbers refer to `auenkr/temporal-rs` Actions.

```text
StartWorkflowExecution trace OK 52051266755 —
GetMutableState trace + error 52051242246 52051242246
PollMutableState trace + error 52051242246 52068719585
ResetStickyTaskQueue trace + error 52068719585 52068719585
UnbindSession fixture 52068719585 —
RecordWorkflowTaskStarted trace OK 52051266755 —
RecordActivityTaskStarted trace OK 52051266755 —
RespondWorkflowTaskCompleted trace + error 52051266755 52051266755
RespondWorkflowTaskFailed forwarded 52076960140 —
IsWorkflowTaskValid trace + error 52068719585 52068719585
RecordActivityTaskHeartbeat fixture 52065238300 —
RespondActivityTaskCompleted trace + error 52051266755 52051266755
RespondActivityTaskFailed fixture 52065238300 —
RespondActivityTaskCanceled fixture 52065238300 —
IsActivityTaskValid unobserved — —
SignalWorkflowExecution trace OK 52051266755 —
SignalWithStartWorkflowExecution trace + error 52068719585 52068719585
ExecuteMultiOperation trace + error 52051242246 52051242246
RemoveSignalMutableState trace + error 52068719585 52068719585
TerminateWorkflowExecution fixture 52068719585 —
DeleteWorkflowExecution trace OK 52051266755 —
ResetWorkflowExecution forwarded 51595126496 —
UpdateWorkflowExecutionOptions trace + error 52060752720 52060752720
RequestCancelWorkflowExecution trace OK 52051266755 —
ScheduleWorkflowTask trace + error 52068719585 52068719585
VerifyFirstWorkflowTaskScheduled trace + error 52068719585 52068719585
RecordChildExecutionCompleted error only 52068719585 52068719585
VerifyChildExecutionCompletionRecorded trace + error 52068719585 52068719585
DescribeWorkflowExecution trace OK 52051266755 —
ReplicateEventsV2 fixture 52108874902 —
ReplicateWorkflowState fixture 52051239555 —
SyncShardStatus trace + error 52051242246 52051242246
SyncActivity trace + error 52051252090 52051242246
DescribeMutableState trace + error 52051242246 52062569311
DescribeHistoryHost trace + error 52051242246 52062569311
CloseShard trace OK 52051242246 —
GetShard trace OK 52051242246 —
RemoveTask trace + error 52051242246 52051242246
GetReplicationMessages trace + error 52051242246 52051242246
GetDLQReplicationMessages trace + error 52051242246 52051242246
QueryWorkflow trace OK 52051266755 —
ReapplyEvents fixture 52068719587 —
GetDLQMessages trace + error 52051242246 52051242246
PurgeDLQMessages trace + error 52051242246 52051242246
MergeDLQMessages trace + error 52051242246 52051242246
RefreshWorkflowTasks trace + error 52068719585 52068719585
GenerateLastHistoryReplicationTasks trace + error 52051242246 52051242246
GetReplicationStatus trace OK 52051242246 —
RebuildMutableState trace + error 52051242246 52051242246
ImportWorkflowExecution fixture 52108874902 —
DeleteWorkflowVisibilityRecord fixture 52051239582 —
UpdateWorkflowExecution trace OK 52051266755 —
PollWorkflowExecutionUpdate trace OK 52051266755 —
StreamWorkflowReplicationMessages fixture 52051278316 —
GetWorkflowExecutionHistory trace + error 52051242246 52062569343
GetWorkflowExecutionHistoryReverse trace + error 52062569385 52062569385
GetWorkflowExecutionRawHistoryV2 trace + error 52068719623 52068719623
GetWorkflowExecutionRawHistory trace + error 52051242246 52051242246
ForceDeleteWorkflowExecution fixture 52051239582 —
DeleteExecution fixture 52051239582 —
GetDLQTasks trace + error 52051242246 52051242246
DeleteDLQTasks trace + error 52051242246 52051242246
ListQueues trace + error 52051242246 52051242246
AddTasks trace + error 52051242246 52051242246
ListTasks trace + error 52051242246 52051242246
CompleteNexusOperation fixture 51658568818 —
CompleteNexusOperationChasm fixture 52076550221 —
InvokeStateMachineMethod error only 52051242246 52051242246
DeepHealthCheck trace OK 52051242246 —
SyncWorkflowState trace + error 52051242246 52051242246
UpdateActivityOptions fixture 52065238300 —
PauseActivity fixture 52065238300 —
UnpauseActivity fixture 52065238300 —
ResetActivity fixture 52065238300 —
PauseWorkflowExecution forwarded 51595121122 —
UnpauseWorkflowExecution forwarded 51595121122 —
StartNexusOperation trace + error 52051269715 52051269715
CancelNexusOperation error only 52051269715 52051269715
PollWorkflowExecutionTimeSkipping trace + error 52051242246 52051239534

```

## Next combined verification window

For the next planned integration check, use artifact discovery from
`c800a1b74` against one full candidate SHA before scheduling missing
windows. At `962e527541c65470598d63ffd9f33c0238916ff4`, CI 52139820504,
eager 52139816801 and import 52139799790 passed. These runs do not
establish a three-window inventory. Coverage for that revision is unknown.

Reuse compatible successful Evals runs. For missing windows use
frontend=go, history=rust, matching=go, worker=go and iterations=1.
Use history_handoff with history_trace=false for default and DLQ,
history_sync with history_trace=false for enabled SyncActivity, and
dispatch all with history_trace=true for PEERS via workflow_dispatch.
Keep the full SHA and three distinct run IDs for the artifact join.
Keep the earlier 7398d4ca8 capture separate. No service runs were
requested at queue time.
