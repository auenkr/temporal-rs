# History landing evidence

The frozen candidate is `be268a7e48f8b97e3e7d29d2349ab32c196828c2`. The comparison
`7398d4ca81d2bc6ac7393bbcc06e9ebaeec0a0ad` changes only eval files and adds
the checker workflow. Git records the same Rust tree
`b9f918df44f7ee7cd692d689dad63386dca36aa1` and Go submodule
`6f1263af4e13f70502187053004d4680d582e043` for both. The comparison ports
`d8558c228`, preserving the child close-race hook and Nexus cancellation
replay checks. It enables history.enableSignalWithStartFromWorkflow in the
multi-service eval configuration, as in the earlier capture suite.

## Strict reports

Each TSV uses LF line endings and preserves the five columns of the Actions methods.tsv for its own
revision. The linked checker runs retain the corresponding evidence.json.
Counts require matching OK signatures. They do not certify payload equality,
all request variants, or a specific Rust owner across an entire handoff.

| Revision | Checker run | Artifact | Success | Rejection only | Unobserved |
| --- | --- | --- | ---: | ---: | ---: |
| [04467fbd5](04467fbd5.tsv) | [52189118720](https://github.com/auenkr/temporal-rs/actions/runs/52189118720) | 18008016384 | 70 | 2 | 7 |
| [be268a7e4](be268a7e4.tsv) | [52227056439](https://github.com/auenkr/temporal-rs/actions/runs/52227056439) | 18021099671 | 40 | 1 | 38 |
| [7398d4ca8](7398d4ca8.tsv) | [52230438135](https://github.com/auenkr/temporal-rs/actions/runs/52230438135) | 18023074909 | 70 | 2 | 7 |

Frozen HANDOFF 52224364920, SYNC 52224368672 and PEERS 52224374019 include
the default and legacy DLQ, enabled SyncActivity and traced peer inventories.
All 30 missing successes and the missing CancelNexusOperation rejection were
unobserved. None changed to a paired failure. The earlier default HANDOFF
contained extra direct calls covering activity administration and terminal
responses, workflow tasks, validity, signals, options, session unbinding,
child completion, workflow controls, deletion, reverse and raw reads, and
system Nexus. Neither report assigns a method solely to unmatched rows.

The frozen PEERS window retained ten unmatched rows on successful methods.
DescribeWorkflowExecution (4) and RecordWorkflowTaskStarted (2) had Unknown
messages containing lane-specific workflow and run IDs in queue_executors.
RecordActivityTaskStarted had four Rust-only Matching OK observations in
cancellation, child_workflow, visibility_list and workflow_activity.
Keep these visible without inferring a request failure from a missing row.

## Independent evidence

The predecessor `b134bffd0` passed full CI 52218666927, completed predecessor
52218663210, running conflict 52218698890 and closed fork 52218706053. Both
owners preserved the previous closed outcome and new current pointer across
delayed delivery. No branch-only closed-run caller was integrated.

On the frozen candidate, 52220322412 passed 19 receiver checks and 52220321911
passed eight delayed failover checks. ReapplyEvents 52224452765, state replication
52224459507, four-way import 52224463072, native stream 52224467237 and untraced
Nexus completion 52224571759 passed. The incompatible traced Nexus dispatch
52224477257 was canceled before execution. These checks do not add strict rows
or substitute for listener-bound supplemental archives.

## Remaining scope

See the [production routing audit](../history-production-routing-be268a7e4.md).
The frozen revision lacks two CHASM service routes and twelve methods across
Activity, Scheduler and Nexus. Versioned task handling, enabled pagination and
replication task and branch support remain incomplete inside HistoryService.
Delayed termination after displacement failed the Rust comparison 52223874567
on the fixture-only child. Fix `ccc61c3f1` passed 52224916664 separately and
belongs to a future candidate. Neither system cancellation nor unregistered
state-machine invocation has a successful target in pinned Go. Keep them
distinct from successful CHASM cancellation. Additional trace instrumentation
is optional for runtime behavior but required for direct evidence claims.

## Comparable capture result

HANDOFF 52227596536, SYNC 52227603849 and PEERS 52227610984 passed on
`7398d4ca8`. The unchanged strict checker used all three inputs. Comparing
the results with `04467fbd5` shows identical method names, outcomes, successful
tests and rejection tests on all 79 rows. Restoring the probes recovered
all 30 additional successes and the system cancellation rejection without
a service change. The 40 to 70 difference measures capture coverage.

Only two unmatched-row counts changed relative to `04467fbd5`. Both went
from zero to one. In PEERS, Go Matching recorded an extra queue_executors
RecordWorkflowTaskStarted Unknown with workflow and run IDs. Go Frontend
recorded an extra child_workflow RespondWorkflowTaskCompleted Unknown with
message "Workflow task not found." The comparison has ten unmatched rows
in total, including four each on DescribeWorkflowExecution and
RecordActivityTaskStarted. The strict result retains all of them. It cannot
determine whether the differences are timing-sensitive or semantic.

CancelNexusOperation and InvokeStateMachineMethod remain rejection-only.
The seven unobserved methods are CompleteNexusOperation,
CompleteNexusOperationChasm, ImportWorkflowExecution, ReapplyEvents,
ReplicateEventsV2, ReplicateWorkflowState and StreamWorkflowReplicationMessages.
The independent checks above used the original frozen SHA. Do not combine
them with this instrumented report to claim 77 same-revision successes.

## Landing decision

[Full CI 52222541464](https://github.com/auenkr/temporal-rs/actions/runs/52222541464)
passed on `be268a7e4`, including the workspace check, default PostgreSQL
service swaps and eight isolated Worker controls. The optional timing audit,
Matching acceptance and Matching coverage jobs were skipped. They do not
account for the production gaps listed above. No failed required job remains
in this recorded set. Full endpoint interchangeability remains unverified.

Separate follow-up `d1f285999` passed seven focused operator, poll, delete
and reuse comparisons in 52229808911. It retains one missing-execution helper
in Describe and the shared worker/operator mutation path. It does not change
the frozen results. Do not include follow-up production changes in the
frozen evidence without a new verification revision.
