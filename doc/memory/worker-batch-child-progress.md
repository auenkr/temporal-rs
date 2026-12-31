# Cancellation progress on the shared parent

Base b9de5c6df, pinned Go 6f1263af4e13f70502187053004d4680d582e043.
The [earlier child coordinator](https://github.com/auenkr/temporal-rs/blob/04a6dd4f4/doc/memory/worker-batch-child-coordinator.md)
had no pending parent activity. Both Frontends returned 0/0 while running
and after stop, even when the first target had recorded the child request.

Pinned Go service/frontend/workflow_handler.go (DescribeBatchOperation)
and Rust temporal-frontend/src/workflow_handler/batch/jobs.rs read the
completed memo only on completion. Otherwise both read the first pending
activity heartbeat. Go History includes pending activities in closed
execution descriptions. A child heartbeat alone cannot populate the parent.

Select only child_progress in worker-query-ledger.yml. The isolated Go SDK
coordinator waits for the child run ID and starts one reporting activity.
It matches each target run's cancellation origin to the child run and its
initiation event before counting it once. The activity heartbeats the
pinned batcher's HeartBeatDetails. Both workflows wait for independent
verification on completion, when the parent publishes normal memo stats.
The original controls wait for a persisted heartbeat before checking Describe
and releasing or stopping the child.

This tests two explicit targets with the stock Worker stopped, Go History
and Matching, and a dedicated SDK child queue. Polling whole histories
every 250 ms is an eval technique. The interval between
reporter completion and memo publication, competing pollers,
replay compatibility and query restart undercounts remain outside coverage.

[Focused Actions job](https://github.com/auenkr/temporal-rs/actions/runs/53035233502/job/164221132442)
passed at 89124a2b1. Both live Frontends returned these exact counts.

| Scenario | Running | Final Describe | Target requests |
| --- | --- | --- | --- |
| Release second target | 1/2 | Completed 2/2 | 2 |
| Stop after first acknowledgment | 1/2 | Failed 1/2 | 1 |
| Stop without child poller | 0/2 | Failed 0/2 | 0 |

All six arms had zero reported operation failures and zero stranded children.
The earlier run 53033624744 failed to compile the fixture due to a reused
options variable. The corrected run used a temporary branch push trigger,
removed after verification. The manual input defaults to false.

## Stop before the first heartbeat

[Focused Actions job](https://github.com/auenkr/temporal-rs/actions/runs/53037264353/job/164227875917)
passed all ten arms at bc3762899 from a40546479, including the six controls.
A channel holds the reporting activity before its first heartbeat through
terminal Describe. Both before and after StopBatchOperation, the parent has
one pending activity on attempt one with no heartbeat details. The polled
case also waits for the child to acknowledge the first external request.

| Both Frontends | Running | Final Describe | Target requests |
| --- | --- | --- | --- |
| early | 0/0 | Failed 0/0 | 1 |
| early-unpolled | 0/0 | Failed 0/0 | 0 |

Each response still listed both targets and zero operation failures. Both
parent and child terminated in every early arm. Target histories independently
confirmed exact request counts and child origins. A zero total here means
no reported progress and cannot establish that no cancellation occurred.
Pinned Go and Rust agreed, so no service change was warranted. The barrier
covers a reporter that has started before stop. It does not exercise a
heartbeat RPC already in flight.

## First heartbeat in flight at stop

From 559e1e84f, child_progress adds two more cases per Frontend. Only
the disposable Actions build patches pinned Go History. The gate in
evals/worker/testdata/child_heartbeat_gate.py pauses outside the workflow
lock in recordactivitytaskheartbeat.Invoke. It selects the eval job and
the special request identity, then keys the barrier by parent run ID.
The normal workflow update, status checks and response are unchanged.

After matching the first cancellation to the exact child run and initiation
event, the reporter sends one explicit RecordActivityTaskHeartbeat RPC
with its SDK activity token and a 1/2 payload. The second target stays
blocked. The test waits for History to reach the barrier, checks running
Describe, stops the batch, waits for both terminations and checks terminal
Describe while the RPC is outstanding. Only then does it release History,
check the RPC outcome, reread terminal counts and verify both target histories.

[Initial probe](https://github.com/auenkr/temporal-rs/actions/runs/53038936982)
observed context cancellation before release in all four new arms when the
RPC inherited the activity context. To measure the server outcome, the
corrected probe uses a ten-second RPC context derived from the test arm.
This isolates commit order from SDK cancellation and heartbeat throttling.
It does not claim that a normal SDK caller receives the late reply.

[Focused Actions job](https://github.com/auenkr/temporal-rs/actions/runs/53040651800/job/164238984826)
passed all 14 arms at 322016f37. Both Frontends returned the following.

| Commit order | Running | Failed before reply | Heartbeat reply | Failed after reply | Requests on first / second |
| --- | --- | --- | --- | --- | --- |
| Stop first | 0/0 | 0/0 | NotFound | 0/0 | 1 / 0 |
| Heartbeat first | 1/2 | 1/2 | OK | 1/2 | 1 / 0 |

Both executions remained listed with zero operation failures. No child was
stranded. The late reply changed neither terminal count. The first target
had a recorded child cancellation even when the heartbeat update was
rejected after termination. No Go/Rust discrepancy warranted a service
change. This uses Go History in both arms and compares Frontends only.

## Rust History with both Frontends

[Focused Actions job](https://github.com/auenkr/temporal-rs/actions/runs/53042545975/job/164245243220)
passed all 18 arms at ec3f8874c from d9f820ada. The same job ran the 14
pinned Go History controls, replaced History with Rust and repeated both
commit orders through each Frontend. It checked both service executables
before each group and used separate namespaces. Matching stayed Go.

The disposable build inserts rust/evals/child_heartbeat_gate.rs around the
Rust handler's engine call. The first barrier precedes lease acquisition.
The second follows successful persistence and lease release. The same
independently bounded RPC and strict history assertions apply to both engines.

| All four History and Frontend pairs | Running | Failed before and after reply | Reply | Requests on first / second |
| --- | --- | --- | --- | --- |
| Stop first | 0/0 | 0/0 | NotFound | 1 / 0 |
| Heartbeat first | 1/2 | 1/2 | OK | 1 / 0 |

All eight in-flight arms reported zero operation failures and terminated
both parent and child. No service discrepancy surfaced. The swap occurs
between groups, so this does not cover changing History during the RPC.
Select child_progress in worker-query-ledger.yml to reproduce. The temporary
branch trigger was removed and the manual input remains off by default.

## Sequential replacement during the first heartbeat

From ac5323a9b, the child_progress probe also holds Go Frontend and Matching
fixed while crashing History before the update or after persistence but
before the response. Each boundary runs Go to Go, Go to Rust, then Rust
to Go in separate namespaces. The reporter uses longer timeouts only in
these arms so the same attempt can survive membership convergence.

The caller must still be waiting at the crash. The harness reaps the source,
waits for the bounded call to fail, then starts the replacement after ring
removal. This prevents a retry from populating missing progress. It checks
source and replacement executables, PID changes, the same parent run and
reporter attempt one. It reads running counts on both hosts, then stops
through the replacement and checks terminal counts, both terminations and
target histories. The existing stop-first label means a pre-update crash in
these arms. Stop occurs after recovery. No live RPC connection is migrated.

[Focused Actions job](https://github.com/auenkr/temporal-rs/actions/runs/53044850838/job/164252883758)
passed at 840e23d83. All 18 existing controls and six replacement arms
passed. Each replacement logged a transport failure for the held call.

| Go to Go, Go to Rust and Rust to Go | Running before crash | Running after restart | Failed after stop | First / second requests |
| --- | --- | --- | --- | --- |
| Before update | 0/0 | 0/0 | 0/0 | 1 / 0 |
| After commit before reply | 1/2 | 1/2 | 1/2 | 1 / 0 |

Every replacement retained both target entries with zero reported errors.
Both parent and child terminated and no second cancellation occurred.
A transport error alone cannot distinguish these persistence outcomes.
No production changes were needed. This covers sequential replacement on
shared disposable PostgreSQL with the stock Worker stopped.

## Visibility-selected targets

From 9d31cea36 select query_child in worker-query-ledger.yml. The stock
Worker remains stopped. The SDK coordinator accepts the scoped query
`WorkflowId IN ('first','second')` with no explicit executions. A selection
activity applies pinned Go's running-or-paused cancellation predicate and
follows visibility cursors with page size one. Its completed result freezes
the selected workflow and run pairs before the child starts. Sorting by ID
makes the first cancellation deterministic. The reporter still counts only
verified target origins, never the number of rows missing from visibility.

The fixture separately checks the starting run pairs, the remaining eligible
set, exact target request multiplicity and an excluded running control.
Public Describe must echo the original query and return no explicit targets.
The ordinary stop and completion cases wait for the first target to leave
the eligible set before reading running counts. The earlier explicit input
remains available through child_progress. The two inputs default to false.

[Focused Actions job](https://github.com/auenkr/temporal-rs/actions/runs/53049090527/job/164266791325)
passed all 34 query arms at ad1e8f99f. The previous job stopped on import
order before executing tests. Each of the four Go/Rust Frontend and History
pairings passed the same seven cases with zero operation errors.

| Case | Running | Terminal | Target requests |
| --- | --- | --- | --- |
| Complete | 1/2 | Completed 2/2 | 2 |
| Stop after persisted progress | 1/2 | Failed 1/2 | 1 |
| Unpolled with persisted estimate | 0/2 | Failed 0/2 | 0 |
| Early stop | 0/0 | Failed 0/0 | 1 |
| Early unpolled stop | 0/0 | Failed 0/0 | 0 |
| Stop before heartbeat commit | 0/0 | Failed 0/0 | 1 |
| Heartbeat committed before stop | 1/2 | Failed 1/2 | 1 |

Six additional sequential replacements through Go Frontend matched the
explicit controls. Go to Go, Go to Rust and Rust to Go retained 0/0 before
commit and 1/2 after commit through recovery and stop. Each had one request.
All 34 excluded controls stayed running and no child was stranded.

No Frontend or History count difference was observed. This adds query
selection to the isolated SDK coordinator only. It does not resolve the
[stock Worker partial-page restart undercount](worker-batch-count-parity.md),
exercise simultaneous shared polling, or establish snapshot isolation
while visibility is changing during selection.
