# Signals and cancellation during first workflow task backoff

The live fixture uses a five-minute WorkflowStartDelay and an isolated
workflow and task queue per case. Run the focused terminal_business_ids
matrix with EVALS_DELAYED_REQUESTS=true. Each History implementation
stays up as the public Frontend changes from Go to Rust. Each Frontend
writes and reads its own cases against the same History. Go Matching
delivers the task. All interactions use public WorkflowService calls.

## Pinned semantics

In service/history/api/signalworkflow/api.go a plain signal suppresses
task creation while IsWorkflowPendingOnWorkflowTaskBackoff is true.
RequestCancelWorkflowExecution takes the new-workflow-task path in
service/history/api/requestcancelworkflow/api.go. SignalWithStart on an
existing run separately checks history.enableSignalWithStartWorkflowTaskBackoff
in service/history/api/signalwithstartworkflow/signal_with_start_workflow.go.
The default is false. Changing that setting changes the expected order.

The eval checks the open run and its future execution time. It sends
the same signal twice, checks the response links and recorded request ID,
rejects a mismatched first execution run ID with NotFound, then sends
the same valid cancellation twice. A worker receives one task and
explicitly completes it with CancelWorkflowExecution. Requesting
cancellation alone does not close the run. The worker's history must
match the public read including signal and cancellation attributes.

The two expected event sequences differ at positions three and four.

| Event ID | Plain signal | SignalWithStart on an existing run |
| --- | --- | --- |
| 1 | WorkflowExecutionStarted | WorkflowExecutionStarted |
| 2 | WorkflowExecutionSignaled | WorkflowExecutionSignaled |
| 3 | WorkflowExecutionCancelRequested | WorkflowTaskScheduled |
| 4 | WorkflowTaskScheduled | WorkflowExecutionCancelRequested |
| 5 | WorkflowTaskStarted | WorkflowTaskStarted |
| 6 | WorkflowTaskCompleted | WorkflowTaskCompleted |
| 7 | WorkflowExecutionCanceled | WorkflowExecutionCanceled |

After closure another cancellation succeeds and a fresh signal returns
NotFound. Neither may append an event. Describe, List with ExecutionDuration
below zero, and ListClosed must return the same run, Canceled status and
exact signed difference between close time and scheduled execution time.

## Evidence

[Focused run 52985656749](https://github.com/auenkr/temporal-rs/actions/runs/52985656749)
checked out 2e9b44476 via a84b3031f. Both signal paths passed with
each of the four Go/Rust Frontend and History combinations. All eight
histories contained exactly seven events in the expected order. Each
run's three duration values agreed to the nanosecond and were negative
by about four minutes and 58 seconds. Formatting and Go vet passed.
The initial run 52985213252 stopped on a duplicate eval import and did
not execute the cases.

No production change was indicated. This checks default SignalWithStart
behavior on an existing run. It does not cover starting a new run via
SignalWithStart, enabling the backoff setting, or waiting for the
original five-minute timer to fire.

## Namespace override and timer delivery

Use terminal_business_ids=true with EVALS_DELAYED_REQUESTS=true,
EVALS_SWS_BACKOFF=true and DYNAMIC_CONFIG=config/signal-with-start-backoff.yaml
in the focused evals job. The fixture enables
history.enableSignalWithStartWorkflowTaskBackoff only for the
delayed-sws-backoff namespace. The randomly named namespace in the same
server processes retains the false default. This exercises configuration
selection without restarting History or changing production defaults.

Each case starts an existing delayed run and reads its entire history
immediately after the first signal and again after replaying the same
request ID. Both signal responses must link to that run and request.
The histories must be protobuf-equal, including timestamps and event IDs.
The configured SignalWithStart cases must still have just Started and
Signaled after replay.

* For five-minute backoff, cancellation requests the first task.
  CancelRequested must be event 3 and TaskScheduled event 4, as in the
  plain signal column above. The default SignalWithStart control must
  retain the opposite order.
* For ten-second backoff, a worker polls without any intervening
  cancellation or other mutation. The first task must carry the original
  two events followed by TaskScheduled and TaskStarted. The eval compares
  the server's schedule and start event times with a one-millisecond
  tolerance for persisted timer precision. Completing that task must
  append exactly TaskCompleted and ExecutionCompleted, with matching
  event references. This case checks timer delivery without assuming
  the runner's wall clock matches the server's clock.

[Focused run 52986971661](https://github.com/auenkr/temporal-rs/actions/runs/52986971661)
used verification commit 6d01f0e1b to check out 2a2948a0c. All four
Frontend/History pairs passed the two default controls and two configured
cases, including replay and exact event ordering. On Go History, task
scheduling followed start by 10.002911572s with Go Frontend and
10.002231432s with Rust Frontend. On Rust History the corresponding
intervals were 10.002725889s and 10.003629742s. All four timer histories
closed with six events. All twelve cancellation histories closed with
seven. Go formatting and vet passed. No production change was needed.
These cases apply to existing delayed runs, not creation via SignalWithStart.

## SignalWithStart creates the delayed run

Set EVALS_SWS_CREATE=true and DYNAMIC_CONFIG=config/signal-with-start-backoff.yaml
in the terminal_business_ids job. Leave EVALS_DELAYED_REQUESTS and
EVALS_SWS_BACKOFF unset to skip the earlier existing-run cases.
The new case uses a unique workflow ID and queue. Its first write is
SignalWithStartWorkflowExecution with a ten-second WorkflowStartDelay.
No StartWorkflowExecution request precedes it.

Pinned Go converts the delay to FirstWorkflowTaskBackoff in
ConvertToStartRequest. NewWorkflowWithSignal records the start followed
by the signal and registers the request ID before GenerateFirstWorkflowTask.
The namespace override affects signaling existing runs. It does not
suppress the delay when creating a run. Request ID deduplication is a
separate setting and remains enabled at its default.

The eval verifies Started=true, identical run and first execution run
IDs, a signal link to that run and request, distinct start and signal
payloads, and event IDs 1 and 2. It replays the same request before
timer delivery and after worker completion. Both responses must be
protobuf-equal to the creation response. Each replay compares explicit
run history before the request with current-run history afterward.
The expected lengths are two and six. The timer check measures server
event times, checks the task's original prefix and event references,
and requires exactly one task ending in workflow completion.

[Focused run 52988413346](https://github.com/auenkr/temporal-rs/actions/runs/52988413346)
used verification commit 024bcbc9a to check out 2a560f410. All eight
new runs passed. Each history contained Started, Signaled, TaskScheduled,
TaskStarted, TaskCompleted and ExecutionCompleted in that order. All
sixteen sequential retries preserved both response and history. Task
scheduling followed the start event by 10.002269391s to 10.003790473s
across both settings and all four Frontend/History pairs. These timings
are observations, not a latency guarantee. Go formatting and vet passed.
No production change was indicated. Concurrent retries and disabling
request ID deduplication were outside this run.

## Concurrent SignalWithStart creation retries

Add EVALS_SWS_CONCURRENT=true to the creation fixture above. The normal
visibility client serializes requests at 200 ms intervals, so the creation
burst uses a separate gRPC connection warmed with GetSystemInfo. Four
goroutines clone the same request, including workflow ID and request ID,
then leave a common barrier. The client disables configured gRPC retries.
There is no application retry around a failed burst. Normal inter-service
retry behavior remains enabled.

Require the last client OutPayload observation to precede the earliest
InHeader or InPayload across the four calls. This measures overlapping
client RPCs on one multiplexed connection. It cannot show simultaneous
History transactions or identify which call committed first. Each burst
targets one Frontend implementation. The fixture repeats the burst with
the other Frontend on fresh IDs.

Require identical complete creation responses, including Started=true,
first run ID and signal link. Keep the open and closed sequential replay
checks and the real ten-second timer and worker checks. After completion,
query the disposable PostgreSQL database by namespace and workflow ID.
Require one executions row, next_event_id=7, and a matching completed
current_executions pointer with the original create_request_id. The
six-event history has exactly one signal and one workflow task.

[Focused run 52989774374](https://github.com/auenkr/temporal-rs/actions/runs/52989774374)
used verification commit 96d265522 to check out d98481362. All eight
bursts across four Frontend/History pairs and both namespace settings
passed. The four requests in each burst shared 8.567227 to 24.085726 ms
of measured client overlap. All 32 responses agreed within their bursts.
Each ID had one completed PostgreSQL execution, one matching current
pointer, one signal and a six-event history. First tasks were scheduled
10.001512353 to 10.003486140 seconds after workflow start. Open and
closed replay, formatting and Go vet passed. No production changes were
indicated. This does not test different Frontends concurrently handling
the same workflow ID.

## Concurrent retries split between live Frontends

Set EVALS_SWS_MIXED=true, EVALS_SWS_CONCURRENT=true and
DYNAMIC_CONFIG=config/signal-with-start-backoff.yaml in the focused
terminal_business_ids matrix. This namespace-smoke mode runs directly
after cluster startup, skipping the single-Frontend replacement cases.
The Go public listener stays on 7233. The production Rust Frontend
uses gRPC 9233, membership 9933 and HTTP 9243 on the same loopback
host and shares the cluster's persistence and one History service.

ExpectSecondFrontend requires both WorkflowService health probes to
serve and both Admin DescribeCluster calls to report the same two
Frontend listeners and single History, Matching and Worker members.
Check the live server binaries and PIDs before and after both namespace
cases. Two warmed gRPC channels use explicit passthrough targets.
Call indexes 0 and 2 target Go, 1 and 3 target Rust. Each RPC's gRPC
peer address must equal its assigned listener. Four client payloads
must be sent before the first reply is observed.

The concurrent response, open and closed replay, timer, worker and SQL
checks above still apply. Replay and task completion go through Go.
After replay, the explicit run history on Go must equal the entire
six-event current run history on Rust. These are concurrent public
requests. The test does not force simultaneous execution inside History.

[Focused run 52991306679](https://github.com/auenkr/temporal-rs/actions/runs/52991306679)
checked out fe7391b9b via 1c2893f3d. Both jobs passed membership and
process checks. The 16 concurrent calls split evenly between the two
listeners. All four replies per burst were identical with Started=true.
Every burst produced one completed execution, one matching current
pointer, one signal and identical six-event histories on both listeners.
Sequential replay during backoff and after closure also passed.

| Shared History | Backoff | Four-call overlap (ms) | Start to first task scheduled (s) |
| --- | --- | ---: | ---: |
| Go | default | 7.235701 | 10.002650707 |
| Go | enabled | 5.718498 | 10.002193502 |
| Rust | default | 17.943351 | 10.003315066 |
| Rust | enabled | 14.633649 | 10.002724355 |

These are single observations per setting. Formatting and Go vet passed.
No production or schema changes were needed.

## Distinct request IDs on the same delayed workflow

Add EVALS_SWS_DISTINCT=true to the mixed fixture. Four callers each
provide a different request ID, identity, start input, signal name and
signal input for one fresh workflow ID. Two calls target each listener.
The first signal must belong to the sole Started=true response and its
start input must be the one recorded. Require a common run and first
execution run ID, plus a request-specific signal link in every response.
Match the four recorded signals by request ID and verify each name,
identity and payload once. Caller index does not establish commit order.

Under the default setting, the first additional signal wakes the run.
The expected prefix is Started, Signaled, Signaled, TaskScheduled,
Signaled, Signaled. With backoff enabled the prefix is Started and four
Signaled events. The timer then schedules the first task as event 6.
In both cases the worker sees the entire prefix, starts task event 7
and finishes with TaskCompleted and ExecutionCompleted at 8 and 9.

Replay all four requests on their opposite listeners before polling and
after completion. The creator's reply must retain Started=true. The
others must retain Started=false. Each reply must match its original
protobuf and each replay group must leave current history unchanged.
Check both Frontends' final histories and one PostgreSQL execution with
next_event_id=10 and the winning create_request_id on the current row.

[Focused run 52992794662](https://github.com/auenkr/temporal-rs/actions/runs/52992794662)
verified d1b6d81b5 via 6808cf68e. All four bursts passed with one
durable run, four signals and nine events each. All 32 cross-listener
replays matched. Go formatting and vet passed.

| Shared History | Backoff | Common client overlap (ms) | TaskScheduled event | Elapsed | Signal caller order |
| --- | --- | ---: | ---: | ---: | --- |
| Go | default | 8.263081 | 4 | 9.624660 ms | 0, 2, 1, 3 |
| Go | enabled | 6.349519 | 6 | 10.001898685 s | 0, 2, 3, 1 |
| Rust | default | 15.616855 | 4 | 63.301819 ms | 2, 0, 3, 1 |
| Rust | enabled | 13.985717 | 6 | 10.003134018 s | 0, 2, 1, 3 |

Even callers used Go, odd callers Rust. All observed creators used Go
Frontend. This verifies Rust as a concurrent signaler and as the peer
replaying the winning request, but does not establish a Rust Frontend
win in a distinct-ID mixed burst. The timing check measures client RPC
overlap only. No production changes were indicated.

## Controlled Rust creator for distinct IDs

Add EVALS_SWS_RUST_FIRST=true to the mixed distinct-ID fixture. Caller
1 sends its request to the Rust listener before any other call starts.
The eval requires Started=true and verifies that the actual peer is
127.0.0.1:9233. The Go listener must then read exactly Started and
Signaled for that run with caller 1's start input, delay, signal input
and request ID. Only after that read succeeds does the fixture release
callers 0 and 2 through Go and caller 3 through Rust.

All three subsequent payload sends must follow the creator response
and precede the first of their own responses. Reported overlap refers
only to these three client RPCs. This is controlled ordering and does
not demonstrate Rust winning the earlier free race. Leaving the flag
unset keeps the four-way release. Both modes check four distinct
signals, a single Started=true, opposite-listener replays before and
after completion, ordered task events, full history agreement and a
single persisted run with the creator's request ID.

[Focused run 52993997631](https://github.com/auenkr/temporal-rs/actions/runs/52993997631)
checked out aea2ad92c via 36b936746. Rust caller 1 created all four
runs under the gate. Go observed the two initial events before release
in every case. Each run finished with four unique signals, nine events,
one SQL execution and a matching current pointer. All 32 cross-Frontend
replays matched. Formatting and Go vet passed.

| History | Backoff | Three-call overlap (ms) | TaskScheduled event | Elapsed from start | Signal caller order |
| --- | --- | ---: | ---: | ---: | --- |
| Go | default | 4.589216 | 4 | 11.696557 ms | 1, 2, 0, 3 |
| Go | enabled | 3.867532 | 6 | 10.002015086 s | 1, 0, 2, 3 |
| Rust | default | 9.942918 | 4 | 20.233463 ms | 1, 2, 0, 3 |
| Rust | enabled | 5.861865 | 6 | 10.002696624 s | 1, 0, 2, 3 |

Only caller 1's position was forced. The other three callers' observed
order is not a guarantee. No production, schema or default changes.
