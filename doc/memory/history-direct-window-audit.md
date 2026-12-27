# History RPCs outside the three standard evidence windows

The retained strict control `52148049301` measured `68ee3ba3c` using HANDOFF `52051242246` (default and enabled legacy DLQ), PEERS `52051266755` (all, history_trace enabled) and SYNC `52051252090` (enabled SyncActivity). Its `methods.tsv` has 40 successful names, 38 unobserved and one rejection-only. Compare those names to the frozen `history-rpc-inventory.md` ledger and the six subsequent upgrades in `ce3a6ab1d:doc/memory/history-m2-rpc-audit.md`. Of 77 historical successes, **37 lacked paired OK rows across all three windows**. The remaining two names are `InvokeStateMachineMethod` (rejection only) and `CancelNexusOperation` (unobserved here, rejection elsewhere). No positive production contract was established for either.

The historical total spans revisions. The list below is a crosswalk to existing evidence, not input to the checker. Some later fixtures only exist on the indicated sibling revisions. The M2 `962e52754` discovery in `history-rpc-evidence-check.md` had no compatible windows. Its coverage is unknown.

## Twelve with separate structured traces in the frozen ledger

| Missing method | Named fixture | Historical run |
| --- | --- | --- |
| GetWorkflowExecutionHistoryReverse | history_reverse | 52062569385 |
| GetWorkflowExecutionRawHistoryV2 | history_raw_v2 | 52068719623 |
| IsWorkflowTaskValid | history_task_validity | 52068719585 |
| ResetStickyTaskQueue | history_sticky_reset | 52068719585 |
| RefreshWorkflowTasks, VerifyFirstWorkflowTaskScheduled | history_task_refresh | 52068719585 |
| VerifyChildExecutionCompletionRecorded | history_verify_child | 52068719585 |
| ScheduleWorkflowTask | history_schedule_task | 52068719585 |
| SignalWithStartWorkflowExecution | history_signal_with_start | 52068719585 |
| RemoveSignalMutableState | history_remove_signal | 52068719585 |
| UpdateWorkflowExecutionOptions | history_options | 52060752720 |
| StartNexusOperation | nexus_standalone with tracing, NexusDirect | 52051269715 |

## Nineteen credited through named direct fixtures in the frozen ledger

| Missing method | Named fixture | Historical run |
| --- | --- | --- |
| UnbindSession, TerminateWorkflowExecution | history_unbind_session, history_terminate_direct | 52068719585 |
| RecordActivityTaskHeartbeat | history_activity_by_id | 52065238300 |
| RespondActivityTaskFailed, RespondActivityTaskCanceled | history_activity_terminal | 52065238300 |
| UpdateActivityOptions, PauseActivity, UnpauseActivity, ResetActivity | history_activity_admin | 52065238300 |
| DeleteExecution, DeleteWorkflowVisibilityRecord, ForceDeleteWorkflowExecution | history_delete | 52051239582 |
| ImportWorkflowExecution, ReplicateEventsV2 | TestHistoryImport | 52108874902 |
| ReplicateWorkflowState | history_replicate_state | 52051239555 |
| ReapplyEvents | history_direct_reapply | 52068719587 |
| StreamWorkflowReplicationMessages | native_stream | 52051278316 |
| CompleteNexusOperation | nexus_completion | 51658568818 |
| CompleteNexusOperationChasm | nexus_backoff, also exercised by nexus_completion | 52076550221 |

## Six later direct successes

| Missing method | Named fixture | Historical run |
| --- | --- | --- |
| ResetWorkflowExecution | history_direct_reset | 52119143684 |
| PauseWorkflowExecution, UnpauseWorkflowExecution | history_workflow_pause | 52119143684 |
| RespondWorkflowTaskFailed | history_wft_failure | 52119143684 |
| RecordChildExecutionCompleted | history_record_child before takeover | 52118161089 |
| IsActivityTaskValid | history_activity_validity | 52124667974 |

## Capture boundary

`production-matrix.sh` exits through the peer report first when `HISTORY_TRACE=true`. Leave that switch off for HANDOFF and SYNC. `historyBaseline` attaches a context-scoped unary interceptor to `historyConn`, verifies the listener and processes before and after, and closes the file before cursor forks or owner swaps. Other direct scenarios can emit JSON to stdout or dedicated artifacts without entering either direct inventory. PEERS wraps the generated Go service client's unary Invoke during stable scenario windows and pairs exact scenario, Go caller, code and message. It excludes restart windows and cannot establish stream success. Dedicated Nexus tracing exits after its own comparison. Merely enabling tracing cannot fold these other sources into the three inventories.

The narrow addition in `75d7d1706502d3bcdd5f66bc2e16499263f3d79f` uses only the original default HANDOFF listener and closed five-event execution. The reverse response must equal the checked forward events in reverse order. The unbounded raw V2 request must return the current version history and the exact ordered PostgreSQL node IDs and bytes. Both require a complete page. No extra workflow, swap, checker input, or normalization rule. Keep branch-switch, pagination, negative and multi-owner coverage in the dedicated fixtures. For future captures, fence owner phases before crediting any mixed-leg success and use a separate stream completion contract for the bidirectional method.

## Verified narrow delta

`wip/m5-history-direct-evidence` starts at `c85e82c20` (M2 `962e52754` plus the existing checker). Pick `75d7d1706` for the two fixture changes only. Evals `52149183939`, job `161255849193`, artifact `17992877773` passed on that commit with `scenario=history_handoff`, `iterations=1`, tracing off, Rust History and Go peers against all Go. Both `history-baseline/{go,rust}/calls.jsonl` files contain one empty-message OK per added method at `127.0.0.1:7234`. Legacy DLQ reports both unobserved as intended.

Unchanged checker discovery `52152368994`, artifact `17992518347`, accepted both rows as `success history_handoff` with zero unmatched rows. HANDOFF alone yielded 29 successes, two rejection-only and 48 unobserved. PEERS and SYNC are missing on this exact SHA. Do not combine this partial result with the historical 40 or infer a fresh three-window total. No other service suite was dispatched.

## Eight additional direct successes in the default HANDOFF window

From `aaab252fb`, take `2fd2e475f0c3645dcf6fe8aa25925d02ea1d3e43` for
fixture changes only. [Evals 52153014604](https://github.com/auenkr/temporal-rs/actions/runs/52153014604)
job `161268113603`, artifact `17994482123`, compared all Go with Rust History
and Go peers using `history_handoff`, one iteration, tracing off. The existing
listener and process proofs enclose all three workflows on the original owner.
No swap occurs inside the new calls. The legacy DLQ inventory leaves all eight
unobserved. The checker and production services are unchanged.

- PauseActivity, UpdateActivityOptions, ResetActivity and UnpauseActivity reuse
  the admin round and resume path. They check missing IDs, pause replay and
  conflict, applied and restored options, attempts and paused state.
- RecordActivityTaskHeartbeat uses a by-ID token before nonretryable failure.
  Read the persisted checkpoint, timestamp and attempt before finishing.
- RespondActivityTaskFailed and RespondActivityTaskCanceled reuse the initial
  terminal cases including premature cancellation, both token replay forms,
  removal from persisted activity state and exact terminal history events.
- TerminateWorkflowExecution cleans up all three runs. Check each response
  and the final history event's reason and identity.

[Unchanged checker discovery 52155557005](https://github.com/auenkr/temporal-rs/actions/runs/52155557005)
artifact `17994059507` accepted all eight as paired successes, including
matching errors for the four admin and two terminal methods. HANDOFF alone
now has 37 successes, two rejection-only and 40 unobserved across 79 methods.
PEERS and SYNC were absent on this revision. Do not add other revisions to
this count. Dedicated takeover, SDK and broader termination cases were not
rerun. The new capture establishes only the original owner phase.

## Five workflow task successes on one original owner

From `d9ed743a3`, pick `39a9d23e356c392ccc87081a42fcd46a0beb25cf` for
fixture changes only. [Evals 52156216120](https://github.com/auenkr/temporal-rs/actions/runs/52156216120)
job `161278424569`, artifact `17995007695`, ran `history_handoff` once
with tracing off, comparing pinned Go against Rust History with Go peers.
The default listener proof encloses one additional workflow on a unique
queue. The five methods are unobserved in the legacy DLQ inventory.

- IsWorkflowTaskValid accepts event 2 at the stored stamp, rejects a stale
  stamp and a future event with false, and returns NotFound with the exact
  completed-workflow message after closure.
- VerifyFirstWorkflowTaskScheduled and first-task ScheduleWorkflowTask replay
  leave the execution version, next ID and persisted info unchanged.
- RefreshWorkflowTasks increments the record version once while preserving
  pending event 2, next ID 3 and version histories. Polling delivers attempt 1
  with started ID 3. This probe does not count regenerated transfer rows.
- ResetStickyTaskQueue clears the live sticky binding and timeout while the
  persisted execution stays unchanged. ScheduleWorkflowTask then schedules
  event 5 on the idle run. The normal queue delivers the task for completion.

[Checker discovery 52158738094](https://github.com/auenkr/temporal-rs/actions/runs/52158738094)
artifact `17995815473` accepted all five with zero unmatched rows. HANDOFF
alone yielded 42 paired successes, two rejection-only and 35 unobserved.
PEERS and SYNC were absent. No dedicated task suites or takeover phases were
rerun. No changes to production, checker logic or normalization.

## Six direct signal, priority and session methods

Base `31898a805`. All six were unobserved in discovery `52158738094`.
Pick `2c81a273651494dd7502a1cd0855d59d26ea4e08` for fixtures only.
[Evals 52159406460](https://github.com/auenkr/temporal-rs/actions/runs/52159406460)
job `161288562435`, artifact `17995779568`, ran one `history_handoff`
iteration with tracing off, all Go versus Rust History with Go peers.

- SignalWithStartWorkflowExecution checks create, follow and replay links and
  stable SQL state. RemoveSignalMutableState twice removes only the follow ID.
  SignalWorkflowExecution twice restores it with one additional signal event.
  SQL and persisted mutable state agree on the requested IDs.
- UpdateWorkflowExecutionOptions sets priority, merges the key while keeping
  fairness fields, then repeats the merged value. Two events and the stored
  priority confirm the change. The repeat returns no update time.
- RecordWorkflowTaskStarted binds a real session. UnbindSession preserves the
  wrong-queue binding, clears the matching one and tolerates replay. Persisted
  session and sticky fields change while the recorded start remains intact.

[Unchanged discovery 52161880183](https://github.com/auenkr/temporal-rs/actions/runs/52161880183)
artifact `17996977205` accepted all six with zero unmatched rows. Missing
namespace errors match for signal-with-start and unbind. Closed removal returns
matching NotFound. The legacy DLQ report has none of these six methods.
Single-revision HANDOFF totals are 48 paired successes, two rejection-only and
29 unobserved. PEERS and SYNC are absent. Two methods (ordinary signal and
task start) may overlap other windows. This is a direct-window result only.
No owner swap, deployment override or dedicated suite rerun in this capture.

## Strict three-window union at 2c81a2736

[Checker 52165116389](https://github.com/auenkr/temporal-rs/actions/runs/52165116389)
ran unchanged in strict mode at `2c81a273651494dd7502a1cd0855d59d26ea4e08`
with the same measured SHA and Go `6f1263af4e13f70502187053004d4680d582e043`.
Artifact `17998385588` contains `methods.tsv` and `evidence.json`. The 79
methods split into **59 paired successes, 19 unobserved, one rejection-only
and zero unmatched-only**. A paired OK wins even if other rows do not pair.

| Window | Actions run | Artifact | Distinct paired OK methods | Exclusive |
| --- | --- | --- | ---: | ---: |
| HANDOFF including legacy DLQ | [52159406460](https://github.com/auenkr/temporal-rs/actions/runs/52159406460) | 17995779568 | 48 | 25 |
| PEERS | [52162249927](https://github.com/auenkr/temporal-rs/actions/runs/52162249927) | 17997706400 | 14 | 10 |
| SYNC | [52162902917](https://github.com/auenkr/temporal-rs/actions/runs/52162902917) | 17997649697 | 22 | 1 |

HANDOFF was reused. Only the missing `all` with History tracing and
`history_sync` without tracing ran, one iteration with Rust History and Go
peers against all Go. Evals shares a concurrency group per ref for these
scenarios. Initial SYNC 52162245535 was canceled and excluded. Use separate
refs pinned at the measured commit or dispatch sequentially.

Two methods appear in all three windows, GetMutableState and
GetWorkflowExecutionHistory. HANDOFF and PEERS alone share RecordWorkflowTaskStarted
and SignalWorkflowExecution. HANDOFF and SYNC alone share 19. PEERS and SYNC
share no further methods. Starting at 48, PEERS adds 10 and SYNC adds only
SyncActivity, previously rejection-only in HANDOFF.

Eight unmatched PEERS rows remain across two successful methods. For
DescribeWorkflowExecution, queue_executors has two frontend Unknown errors
per side with distinct workflow and run IDs in the messages. RecordActivityTaskStarted
has four Rust-side-only Matching OKs in cancellation, child_workflow,
visibility_list and workflow_activity. It pairs in queue_executors and
transfer_dispatch. No messages were normalized and no asymmetric row was
credited on its own.

InvokeStateMachineMethod is rejection-only. The 19 unobserved names are
listed below. Absence applies to these inventories, including their unary
capture boundary, and does not invalidate dedicated fixture evidence.

- **Nexus**  CancelNexusOperation, CompleteNexusOperation, CompleteNexusOperationChasm, StartNexusOperation.
- **Deletion**  DeleteExecution, DeleteWorkflowVisibilityRecord, ForceDeleteWorkflowExecution.
- **Replication**  ImportWorkflowExecution, ReapplyEvents, ReplicateEventsV2, ReplicateWorkflowState, StreamWorkflowReplicationMessages.
- **Workflow and activity**  IsActivityTaskValid, PauseWorkflowExecution, UnpauseWorkflowExecution, ResetWorkflowExecution, RespondWorkflowTaskFailed, RecordChildExecutionCompleted, VerifyChildExecutionCompletionRecorded.

### Follow-up on the eight unmatched PEERS rows

Reused PEERS artifact 17997706400 and checker artifact 17998385588 above at
`2c81a273651494dd7502a1cd0855d59d26ea4e08`. Compare `history-peers/inventory.tsv`
with `history-peers/{go,rust}/calls.jsonl`, `baseline.json` and `rust_history.json`.
Both reports passed all five affected scenarios. No replacement trials ran.

**Four deletion rows differ in generated identifiers.** In `queue_executors`
the two frontend DescribeWorkflowExecution errors on each side have code
`Unknown` and the same message text except for workflow and run IDs. Workflow
ID prefixes are `6d09b87f`, `d560810c` on Go and `dc67cfa7`, `421ceef0` on
Rust. The observer in `evals/scripts/history-peers.py` calls `status.Code`
after Invoke returns through the pinned Go `common/rpc/grpc.go` error
interceptor, which converts the status to a service error. This observation
cannot establish the original wire status. `deleteWorkflow` and `wantDeleted`
in `evals/internal/scenarios/queue_executors.go` require visible state before
deletion and eventually typed public NotFound plus zero visible records for
both running and closed runs. Both sides satisfied those checks. Keep the
four exact errors unmatched, including their IDs.

**Four activity rows reflect a routing difference.** Raw successful calls
below count Matching RecordActivityTaskStarted and frontend
RespondActivityTaskCompleted in each scenario window.

| Scenario | Go starts | Rust starts | Go completions | Rust completions |
| --- | ---: | ---: | ---: | ---: |
| cancellation | 0 | 1 | 1 | 1 |
| child_workflow | 0 | 1 | 1 | 1 |
| visibility_list | 0 | 3 | 3 | 3 |
| workflow_activity | 0 | 1 | 1 | 1 |

The inventory collapses repeated tuples, hence six calls yield four rows.
Both Matching clients recorded starts in `transfer_dispatch` and
`queue_executors`. The former explicitly checks zero eager tasks and waits
for stored work before polling. This rules out a blanket missing Go probe.

At Go `6f1263af4`, `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go`
can record a start inline and return ActivityTasks. Eligibility depends on
request, config, versioning and pause state. `handleEagerActivityCandidates`
explicitly generates ordinary tasks on grant denial or Matching failure.
Rust `temporal-history/src/engine/commands.rs` schedules ordinary work unless
paused and `workflow_task_completion.rs` returns no eager activities. This
known optimization gap explains how the observed paths can differ. PEERS
omits command flags, response tasks and task tokens, so it cannot prove a
particular Go grant or correlate individual starts with completions. The
counts alone cannot prove exactly-once execution. No required outcome failed
and forcing eager dispatch to equalize these rows would bypass eligibility
and grant checks. No production or checker change follows from these traces.
The strict union remains 59/79 paired successes, one rejection-only and 19
unobserved. Neither method earns additional coverage from these eight rows.

### Focused eager activity capture

[Evals 52166205428](https://github.com/auenkr/temporal-rs/actions/runs/52166205428)
passed at `552fe6837b999467398cb595fcde1d562c6a7ae7`, artifact `17998264247`.
The `history_eager_peers` scenario runs one iteration with History tracing,
Go Frontend, Matching and Worker, and only History swapped. The Go submodule
was `6f1263af4e13f70502187053004d4680d582e043`. The workflow now pins one
iteration for this selection to avoid the general ten-iteration default.

| History | Eager requests | Inline tasks returned | Matching starts | Completions |
| --- | ---: | ---: | ---: | ---: |
| Go | 6 | 6 | 0 | 6 |
| Rust | 6 | 0 | 6 | 6 |

Both sides passed workflow_activity, child_workflow, cancellation and
visibility_list (one, one, one and three activities respectively). The
focused overlay records ScheduleActivityTask.RequestEagerExecution and the
actual ActivityTasks returned by RespondWorkflowTaskCompleted. A grant here
means a task returned to the worker. It does not imply a separate Matching
rate-limit grant RPC. Matching dispatch is observed at RecordActivityTaskStarted.

`evals/scripts/history-eager.py` checks the per-window listener and process
proofs alongside `history-peers/{go,rust}/calls.jsonl`. It joins each unique
scenario, run and activity ID to a single delivery, then checks the scheduled
event ID and attempt against the completion. All twelve deliveries across
both sides were attempt one, with no missing or duplicate deliveries or
completions observed. No raw task tokens or payloads are logged by the probe.

This confirms the routing difference in the focused run. It cannot recover
uncaptured fields from the original PEERS run or establish behavior outside
these windows. The focused report is separate from the strict inventory.
No new paired credit, production changes or repeated full suites.

### Workflow activity eager dispatch after the Rust change

[Evals 52171148861](https://github.com/auenkr/temporal-rs/actions/runs/52171148861)
passed formatting, release build and all nine `history_eager_peers` scenarios
on `ba01e8bbc80fdb7829da437a6cb35fad176d95bd`. Artifact `18001147349`
contains the listener proofs, raw calls and Matching logs. Same Go pin as
above, PostgreSQL, one iteration, only History swapped. Earlier 52169007613
stopped at a Rust token buffer type error and supplied no runtime evidence.

On **each** side the original six eager requests returned six inline tasks
and generated zero Matching starts. The five controls each returned no
inline task, stored one Matching activity task before polling, and recorded
one scheduled, started and completed activity event in persisted history.
The controls exercise worker opt-out, namespace disablement, explicit denial,
wrong response length and RPC failure. The last three use an eval-only Go
Matching overlay scoped to disposable queues. Each injected path logged one
grant request per side. All eleven identities per side matched one delivery
and one successful completion at attempt one in the captured windows.

Rust defers candidate starts until commands succeed, skips removed activities
and closed runs, and bypasses normal task generation for candidates. With
grant checks enabled it groups by queue and restores ordinary dispatch for
ungranted items. The start and clock are recorded in the workflow update
before returning a token. This supersedes the earlier ignored-request note
in history.md for workflow activities. No standalone activity changes.

The six positives used the default unchecked grant policy. Versioned workers,
paused runs, same-task cancellation, mixed partial grants and crash recovery
were not independently exercised here. No full PEERS rerun or change to the
strict union. Apply 3c0ec687a and ba01e8bbc together above c9290f8c8.

### Direct activity validity and ordered partial grants

Both runs used `2e3ad58fcd5e67f1f9be2ef1aebe0b8bc65df79e` above the eager
fix, pinned Go `6f1263af4e13f70502187053004d4680d582e043`, PostgreSQL and
Go peers with only History swapped. No production or strict checker edits.

- [HANDOFF 52177543229](https://github.com/auenkr/temporal-rs/actions/runs/52177543229),
  artifact `18002638536`. The workflow portion of `c411ffc01` now uses the
  default original-owner `historyConn` window. `history-baseline/inventory.tsv`
  records `IsActivityTaskValid` as `override success+exact-error`. Each side
  returned true, false, false, true for current, previous, next and current
  stamps. A missing scheduled event returned false. Database mutable state
  was protobuf-equal around these probes. Started and completed activities
  returned false. Empty namespace gave InvalidArgument `Namespace not set on request.`
  and closed workflow gave NotFound `workflow execution already completed`.
  The separate DLQ inventory remains unobserved for this method. Standalone
  component refs are outside this workflow-backed fixture.
- [Eager 52175261847](https://github.com/auenkr/temporal-rs/actions/runs/52175261847),
  artifact `18003410841`. All ten scenarios passed on both sides. The isolated
  Matching overlay required a single ordered batch with priority keys 1, 2, 3
  and one request per item. It supplied grants 1, 0, 1. Both owners returned
  first and last inline (scheduled events 5 and 7). Only middle (6) reached
  Matching. One stored task preceded the poll. Persisted history linked one
  first-attempt start and one completion per scheduled event. Including the
  original cases, each side had eight inline deliveries, six Matching starts
  and fourteen completions. This tests the response to controlled grants,
  leaving real grant policy under contention outside the comparison.

Earlier 52173477445 stopped in Go because `wantStoredTask` searches by byte
substring and the workflow queue contained the activity queue name. Use
independent UUIDs for the two queue names. The one-row guard remains exact.
These runs do not supply a new same-revision three-window union.
