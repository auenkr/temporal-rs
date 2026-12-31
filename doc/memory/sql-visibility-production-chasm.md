# Production CHASM visibility routing

At 4c07ec5db the interop visibility registry recognized only the synthetic
visibilitytest.record component. Its manager comparison could not establish
production alias behavior. In temporal-server the production frontend passes
Unsupported to workflow_handler as the fallback. The handler wraps it in
StandaloneRegistry before constructing the SQL visibility manager. That
wrapper already handles activity.activity, nexusoperation.operation and
scheduler.scheduler. Worker schedule invariants reuse it. History background
and Matching supply empty registries to their workflow managers. The current
CHASM list/count callers are the frontend and Worker schedule invariants.
Do not replace every empty registry with the test registry.

The first missing dependency on the standalone read path was Go's system
alias lookup. WithBusinessIDAlias registers a WorkflowId alias and
chasm/visibility.go accepts that alias with or without Temporal. Rust's
production mapper required exact strings. TemporalActivityId and
TemporalOperationId therefore failed before SQL. TemporalScheduleId had a
separate converter fallback. The production mapper now accepts the prefixed
form only for registered WorkflowId aliases. Ordinary component fields keep
exact spelling. Unknown archetypes still delegate to the existing fallback.
No change to feature checks, namespace replication transport, service
registration, namespace filters, or default division selection.

[Focused run 52947152846](https://github.com/auenkr/temporal-rs/actions/runs/52947152846)
passed at 10e772b32. Dispatch Persistence with only chasm_business_ids
enabled. The Go oracle uses each pinned library's NewNilLibrary registration.
The Rust test checks 36 mapper results including cross-component names and
unregistered prefixed fields. For all six business ID spellings on MySQL,
PostgreSQL and SQLite it checks the generated filter for both the archetype
division and workflow_id. This verifies production mapper and SQL conversion
without starting services or executing SQL. The separate MySQL manager eval
still uses a synthetic registry. Namespace mutation visibility and enabling
non-legacy replication remain outside this change.

## Live frontend handoff

[Focused run 52950206154](https://github.com/auenkr/temporal-rs/actions/runs/52950206154)
passed at fc926f435. Dispatch Persistence with only live_business_ids enabled.
The pinned Go cluster created three activities and three Nexus operations
with paired business IDs on unpolled queues, plus an ordinary workflow
sharing target-0. The harness verified distinct run IDs and replaced only
the frontend with the production Rust temporal-server binary. History,
Matching and Worker stayed on Go with the same PostgreSQL databases.

Each frontend returned one matching run and count one for ActivityId,
TemporalActivityId, OperationId and TemporalOperationId on all three IDs.
WorkflowId list and count returned only the ordinary workflow for target-0.
That gives 26 checked responses per frontend. This verifies live gRPC
routing and division isolation for Go-created rows on PostgreSQL.

[Initial run 52948836259](https://github.com/auenkr/temporal-rs/actions/runs/52948836259)
exhausted Go's default namespace visibility quota of 10 requests per second.
Retrying the entire sequence kept consuming the quota. The focused client
now paces unary calls at five per second on both frontends. Server limits
and feature guards remain unchanged.

## Rust History producer with both frontends

[Focused run 52951377106](https://github.com/auenkr/temporal-rs/actions/runs/52951377106)
passed at c98854e44. Dispatch Persistence with only rust_history_business_ids
enabled. This starts the production Rust binary as the sole History service
on fresh PostgreSQL storage before creating the namespace. The Linux harness
checks the History executable against the Rust server binary via /proc
before creating records and after both read passes. History PID 6751 stayed
in place across frontend replacement from Go PID 6752 to Rust PID 6997.
Matching and Worker remained Go. No service feature or rate limits changed.

Both frontends passed the same 26 list/count checks as the Go producer
fixture. The three pairs of standalone executions matched by both spellings
of their IDs. The ordinary workflow sharing target-0 had a third distinct
run ID and was the sole workflow match. No producer gap was observed for
these open records. This exercise does not cover terminal projections,
other database engines, or a History handoff during a pending write.

## Terminated standalone executions on PostgreSQL

[Focused Actions run 52952376138](https://github.com/auenkr/temporal-rs/actions/runs/52952376138)
passed both History variants at e6490934b with terminal_business_ids=true.
Each job used fresh storage and kept its History producer in place while
replacing pinned Go Frontend with production Rust Frontend. Rust History
PID 6137 served both reads in the Rust job.

The Go client terminated the activity and Nexus operation sharing target-0.
Each frontend listed and counted one closed run per division, including
when filtering by Terminated and the prefixed business ID. Each division
retained two open controls and zero open target-0 runs. The ordinary
workflow query still returned only its original open run. Both terminal
records had the expected run ID, status, close time and duration equal
to close time minus schedule time.

Full terminal list protobufs matched across frontends within each job.
The producers used independent IDs and timestamps and were checked against
the same assertions. Coverage is limited to termination on PostgreSQL.
No production, schema or guard changes were needed.

## Successful standalone worker completions on PostgreSQL

[Focused Actions run 52953455692](https://github.com/auenkr/temporal-rs/actions/runs/52953455692)
passed at 9827b2223 with completed_business_ids=true. The Go and Rust
History jobs each used fresh PostgreSQL storage. The eval gave target-0
a dedicated queue and worker endpoint so neither poll could consume an
open control. Through pinned Go Frontend it polled both tasks, returned
an activity result and answered Nexus StartOperation with synchronous
success using the matching task tokens. No termination RPC was used.

For each producer, pinned Go and production Rust Frontends returned equal
terminal list protobufs. Each division listed and counted one closed run
with the original ID and Completed status, two open controls and zero
open target-0 matches. Close time and duration checks passed. The ordinary
workflow with the same ID remained open with its own run ID. Rust History
PID 7301 stayed in place across frontend replacement from 7302 to 7610.

Both completion paths were supported. This fixture covers visibility reads
through both frontends. It does not exercise completion RPCs through Rust
Frontend, asynchronous Nexus callbacks, or result retrieval. Producer jobs
compare the same invariants on independent runs. No production or schema
change was required.

## Live completion handoff and asynchronous Nexus callbacks

[Focused PostgreSQL run 52954537809](https://github.com/auenkr/temporal-rs/actions/runs/52954537809)
passed at 6e8961c4a with async_business_ids=true. The matrix order is
completion frontend, History. All four Go/Rust combinations passed on
independent databases, including the pinned Go/Go control.

Go Frontend polled the isolated activity and Nexus tasks and accepted an
asynchronous start. PollNexusOperationExecution confirmed the original run,
STARTED stage and operation token before any frontend swap. For Rust writes
the harness then replaced Go Frontend and opened a fresh gRPC connection.
The selected frontend accepted RespondActivityTaskCompleted and returned
HTTP 200 for the namespace-scoped Nexus success callback carrying the
original callback header. The harness checked Rust executable identity
and kept History, Matching and Worker running across frontend changes.

The writer read visibility first, then the other frontend read the same
rows. Full completed list responses matched within each job. Each division
had one Completed target-0 with its original run ID, close time and duration,
two open controls and zero open target-0 matches. The ordinary target-0
workflow remained open and isolated. No blocker or production change was
needed. This covers successful late callbacks after durable start. Early,
duplicate and failure callbacks, result retrieval and Rust task polling
were outside this matrix.

## Failed and duplicate asynchronous Nexus callbacks

[Focused PostgreSQL run 52955518566](https://github.com/auenkr/temporal-rs/actions/runs/52955518566)
passed at c4fd9d485. The async_business_ids matrix exercised all four Go
and Rust completion frontend and History combinations. Each job used a
fresh namespace per outcome and waited for a durable async start.

For success and failure the namespace-scoped HTTP callback returned 200.
After the first terminal visibility read, an identical replay through the
same frontend returned 400, matching pinned Go for standalone operations.
The writer reread the same terminal list protobufs after replay. The other
frontend then returned identical records. Go DescribeNexusOperationExecution
with IncludeOutcome confirmed the original run and either Completed with
the JSON result "done" or Failed with the message "visibility failure".

Each division had one closed target-0 and two open controls. The activity
remained Completed even when Nexus failed. The ordinary workflow sharing
that ID remained the sole open workflow match. No production changes were
required. This covers sequential identical retries after visibility has
converged. Concurrent, conflicting and early callbacks remain untested here.

## Concurrent conflicting standalone Nexus callbacks

[Focused PostgreSQL run 52956579371](https://github.com/auenkr/temporal-rs/actions/runs/52956579371)
passed at a0be7f1da with race_business_ids=true. Each job ran twice in
separate namespaces, reversing goroutine launch order. The two requests
used the same operation and callback tokens after a durable async start.
Both clients waited at httptrace.GotConn before a shared release. This
synchronizes dispatch without forcing server overlap or transaction order.

| Completion frontend | History | First winner | Second winner |
| --- | --- | --- | --- |
| Go | Go | Completed | Failed |
| Go | Rust | Completed | Completed |
| Rust | Go | Failed | Failed |
| Rust | Rust | Failed | Completed |

All eight races returned one HTTP 200 and one HTTP 400. Replays of both
the rejected and accepted callbacks returned 400. Pinned Go Describe with
IncludeOutcome confirmed only the accepted result or failure for the
original run. Both visibility readers returned one winner, zero matches
for the losing status, and equal terminal list protobufs after replay.
The same-ID activity remained Completed, two controls per division stayed
open and the ordinary workflow remained open and isolated.

Each race used one frontend for both requests. The other frontend read
the same database after replacement. Winner order is observational and
is not asserted. No production, schema or guard changes were needed.

## Standalone Nexus callbacks before start acknowledgment

[Focused PostgreSQL run 52957504567](https://github.com/auenkr/temporal-rs/actions/runs/52957504567)
passed at e45bb2392 with early_business_ids=true. Each Go/Rust Frontend
and History combination ran success and failure in separate namespaces.
The selected frontend polled the real Nexus task. Rust jobs switched
frontend before the Nexus poll. The worker held RespondNexusTaskCompleted
until the namespace-scoped HTTP callback returned 200, then sent the
asynchronous start response with the same operation token. This ordering
follows pinned Go's TestHandlerCompletionLinksAreSanitized fixture.

All eight delayed start responses were accepted. After visibility converged,
identical callback replays returned HTTP 400. Go Describe with IncludeOutcome
confirmed the original run with only the expected JSON result or failure.
Both frontends returned the same terminal list protobufs, one matching
terminal run and zero opposite-status matches. The same-ID activity stayed
Completed, both divisions retained two open controls and the ordinary
workflow remained open and isolated.

This covers ordered early delivery through a worker endpoint. It does not
race the acknowledgment against the callback or test callback links.
No production, guard or schema changes were needed.

## Concurrent Nexus callback and worker start acknowledgment

[Focused PostgreSQL run 52958582820](https://github.com/auenkr/temporal-rs/actions/runs/52958582820)
passed at c00b21b53 with concurrent_start_ids=true. Each writer and History
pair exercised one successful and one failed callback on separate runs.
The HTTP client waited at GotConn until the gRPC pacing tick. Both clients
then proceeded without waiting for the other response.

The eval measures HTTP WroteRequest to GotFirstResponseByte and gRPC
OutPayload to first InHeader or InPayload on a shared monotonic clock.
All eight intervals overlapped. The gRPC response was observed first in
every case. Approximate interval intersections in milliseconds follow.

| Frontend | History | Success | Failure |
| --- | --- | ---: | ---: |
| Go | Go | 1.23 | 3.12 |
| Go | Rust | 1.28 | 1.05 |
| Rust | Go | 4.16 | 3.71 |
| Rust | Rust | 6.46 | 3.29 |

The job requires at least one observed overlap per pair. Ordered trials
are logged separately as client_overlap=false. These observations do not
establish History execution order or simultaneous PostgreSQL transactions.

Both requests succeeded in every trial. Callback replay returned HTTP 400.
Pinned Go Describe with IncludeOutcome verified the original run and its
single expected result or failure. The same terminal projections survived
replay and frontend replacement. Each reader found one matching status,
zero opposite-status matches, two open controls per division, a completed
same-ID activity and an isolated open workflow. No production changes
were needed.

## Dispatched cancellation acknowledgment versus terminal completion

[Focused PostgreSQL run 52959689071](https://github.com/auenkr/temporal-rs/actions/runs/52959689071)
passed at 59e560cd3 with concurrent_cancel_ids=true. After durable async
start, the selected frontend requested cancellation and polled a real
CancelOperation task matching the service, operation and token. The race
paired the worker's gRPC cancellation acknowledgment with an HTTP success
or failure callback. The initial cancellation request preceded both.

All eight client intervals overlapped using the timing method above.
The gRPC response arrived first each time. Neither observation establishes
History commit order or PostgreSQL transaction overlap. Same-ID cancellation
replay succeeded and identical callback replay returned HTTP 400. Pinned
Go Describe retained the cancellation reason and the callback's exact
terminal result or failure. Both readers returned one expected terminal
row, zero opposite or Canceled matches, equal projections after replay,
two open controls per division and the isolated ordinary workflow.

Cancellation metadata in Go Describe varied independently of the terminal
operation outcome. Cells show cancellation state and attempt.

| Frontend | History | Success callback | Failure callback |
| --- | --- | --- | --- |
| Go | Go | Scheduled 1 | Scheduled 1 |
| Go | Rust | Scheduled 1 | Succeeded 1 |
| Rust | Go | Scheduled 2 | Scheduled 2 |
| Rust | Rust | Succeeded 1 | Succeeded 1 |

The eval records these observations without asserting a fixed cancellation
state or attempt. The second attempts with Rust Frontend and Go History
remain unexplained. A controlled comparison would need to track dispatch
attempts before the race and distinguish acknowledgment delivery from its
persistence. No production or schema changes were made.

## Controlled cancellation metadata and attempt 2

[Focused PostgreSQL run 52960747376](https://github.com/auenkr/temporal-rs/actions/runs/52960747376)
passed at 3fc2135a1. Dispatch persistence.yml with concurrent_cancel_ids=ordered
for this control. The existing true value selects the free race. Both orders
crossed success and failure callbacks with all four frontend and History
pairs, for 16 distinct executions.

The eval held the polled cancellation task and read the cancellation child
directly from History on port 7234. For acknowledgment first, it waited
for History to report Running with a Succeeded child and a completion time
before posting the callback. All eight children remained Succeeded. For
callback first, History had to report the expected terminal outcome and
Scheduled child before the worker acknowledged. All eight children stayed
Scheduled. The same-ID cancellation replay and duplicate callback did not
advance the held attempt. Go Describe, both visibility readers and the
isolation checks agreed. The ordering is established by server state reads,
independent of client response timing.

Rust Frontend with Go History reproduced attempt 2 twice, once per callback
outcome in the acknowledgment-first cases. Both were already Scheduled at
attempt 2 before either action, with a prior completion timestamp and
server failure "Unavailable: no frontend host to route request to".
The other 14 held tasks were at attempt 1. At pinned Go 6f1263af4,
common/rpc/rpc.go roundTripper.RoundTrip emits this error when the
membership resolver returns zero available frontend hosts. The CHASM
task_handler_helpers_test.go transient service error test covers this exact
wrapped error. cancellation_statemachine.go records failure and completion
time on backoff and increments the attempt on rescheduling.

This establishes a legitimate dispatch retry during frontend replacement
in the reproduced cases. The earlier race did not capture prior failures,
so its specific attempts cannot be attributed retroactively. The underlying
reason for the temporary membership gap was not measured. No persistence
or state transition divergence was confirmed. Production guards are unchanged.

## Frontend registration, readiness and Go History routing

[Focused PostgreSQL run 52962360068](https://github.com/auenkr/temporal-rs/actions/runs/52962360068)
passed at f50f29910 with concurrent_cancel_ids=membership. The disposable
runner instrumented local advertisement and health publication, Go History
resolver changes and HTTP route counts. Both jobs kept Go History running.
Each replaced the single Go frontend immediately before activity completion
and cancellation with Go or Rust. Two cases per writer first ran the normal
business ID visibility checks. No resolver wait or retry override was used.

A real readiness difference was visible in the lifecycle code. Previously
Rust Frontend::start enabled the interceptor and reported Serving before
Running::start called serve and join. Pinned Go WorkflowHandler.Start
waits for membership initialization. Rust now waits asynchronously for the
local monitor before publishing readiness and cancels and joins that task
before draining. Waiting synchronously in start would block the join itself.
This applies to the shared external and internal frontend lifecycle. The
live test exercised the external frontend only.

All traced frontend processes advertised before serving. For the four
writer replacements in each job, the elapsed times from local registration
to one available frontend in Go History were as follows, in milliseconds.

| Replacement | Immediate, ack first | Queries first, ack first | Immediate, callback first | Queries first, callback first |
| --- | ---: | ---: | ---: | ---: |
| Go | 10.3 | 68.8 | 109.9 | 74.1 |
| Rust | 339.4 | 183.1 | 70.3 | 117.0 |

In the first Rust case Go History saw the old host draining and then
removed. Relative to the replacement's registration, local Serving appeared
at +0.08 ms, fixture readiness at +250.2 ms and cancellation at +261.4 ms.
HTTP routing saw zero hosts at +267.7 and +293.3 ms, then one at +426.4 ms.
History reported the held cancellation at attempt 2 with the prior
Unavailable failure. The other seven cases were attempt 1. All eight passed
the ordering, replay, terminal outcome and visibility checks.

This was a single-host handoff propagation gap after local startup. No
persistent loss was observed during the sampled runtime. The Go fixture
also checks its own Admin DescribeCluster rings while Rust uses service
health. Neither proves that History has converged. The local markers are
after Go ring startup and after Rust role advertisement respectively.
These samples do not establish a performance bound or prove that the
readiness change removes the need for dispatch retries.

## Delayed, failed and interrupted local Frontend membership

[Focused PostgreSQL run 52963863244](https://github.com/auenkr/temporal-rs/actions/runs/52963863244)
passed at a6927728d. Dispatch persistence.yml with concurrent_cancel_ids=startup.
One job launched three separate pinned Go and three Rust public frontend
processes against the same live Go peers. The job label reflects the initial
Go cluster. The six process-specific markers identify the implementations.

The Actions-only instrumentation holds each selected process inside local
membership bootstrap before advertisement. Each returned 21 explicit
WorkflowService NOT_SERVING health responses over at least one second.
A missing health service or refused connection cannot satisfy the check.

| Action while held | Pinned Go | Rust |
| --- | --- | --- |
| Release to real bootstrap | Served once after release, clean stop | Served once after release, clean stop |
| Inject bootstrap error | Never served, fatal exit 1 | Never served, fatal exit 1 |
| SIGTERM without release | Never served, exit 0 in 6.2 ms | Never served, exit 0 in 20.8 ms |

Failure required the injected cause and the normal failed-to-start-ringpop
log. Shutdown used the existing 60-second bound with no gate release.
Times are observations from one run. This isolates local initialization
and lifecycle handling. It does not simulate a network partition, exercise
internal frontend TLS or prove remote resolver convergence. No production
or peer retry changes were needed beyond the readiness fix in f50f29910.
