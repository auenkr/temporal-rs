# Workflow ID policies on duplicate starts

Go pin `6f1263af4e13f70502187053004d4680d582e043`. In
`service/history/api/startworkflow/api.go`, a known request ID takes precedence
over conflict and reuse handling. For a fresh request against an existing ID,
`service/history/api/workflow_id_dedup.go` consults conflict for a running
execution and reuse for a closed one. An unknown enum number in the selected
policy yields Internal with that number. Rejecting all unknown values at the
Frontend would also reject requests where Go never consults that policy.

Rust's prost enum getters returned Unspecified for unknown numbers. Candidate
`c8327ba69` carries the raw fields to the shared History resolver and uses
`GoEnum::go_name_of` for diagnostics. Start, SignalWithStart and multi-operation
callers share that resolver. Existing signal routing, deprecated-policy migration,
validation, start-rate checks, error masking defaults and schema are unchanged.

## Live probe

Use the PostgreSQL business-ID matrix with `terminal_business_ids=true`,
`EVALS_WORKFLOW_POLICIES=true` and `DYNAMIC_CONFIG=config/workflow-policies.yaml`
from the evals directory. The config exposes Internal details only for this
isolated test cluster. Keep production masking enabled.

Each Frontend starts its own delayed workflow. A fresh start with conflict 77
and reuse 78 must report conflict 77. Reusing the rejected request ID with
USE_EXISTING attaches it despite reuse 78. Replaying with both unknown values
must return the original run, first run, options-update link and current status
while running and after termination. A fresh ID then reports reuse 78. History
must contain only start, one options update with the attached ID and termination.
This probes public StartWorkflowExecution. SignalWithStart and multi-operation
are compile coverage only for this change.

[Focused run 52995567343](https://github.com/auenkr/temporal-rs/actions/runs/52995567343)
on verification commit `dbe8ae289` checked out candidate `c8327ba69`.
Both PostgreSQL jobs passed (Go History 164088719779, Rust History
164088720231), each with Go and Rust Frontends. All four combinations passed
the exact diagnostics, attachment, replay and history assertions. Go vet,
Rust formatting and the locked server build passed. The pre-fix mismatch
was identified by source inspection, without a separate baseline run.

## SignalWithStart and ExecuteMultiOperation

For the caller-specific probe use `EVALS_POLICY_CALLERS=true` in place of
`EVALS_WORKFLOW_POLICIES` with the same isolated config and matrix. The
public callers differ even with the same conflict 77 and reuse 78 fields.

* SignalWithStart routes a running workflow to signal delivery unless the
  conflict policy explicitly requires termination or failure. The creator
  and a second signal have distinct request IDs. Both responses, including
  their different Started flags and signal links, must replay unchanged
  while running and after termination with the default deduplication setting.
  Only a fresh ID on the closed run reaches reuse 78. Resolve current history
  by workflow ID and check both signal IDs in order and terminal state.
* ExecuteMultiOperation uses a real SDK counter workflow. Replay of the first
  completed update returns 1. A fresh start and update must report Internal
  conflict 77 on start and Aborted on update. The original start request ID
  with a new update ID must increment to 2. After termination, that completed
  update still returns 2 with terminated status. A fresh start and unprocessed
  update must report Internal reuse 78 and Aborted. Current history must
  identify the original run and contain exactly two accepted and completed
  updates. A completed update takes precedence over start policy evaluation.

[Focused run 52997045865](https://github.com/auenkr/temporal-rs/actions/runs/52997045865)
on verification commit `988ef4ce7` checked out `7fa05db2e`. Go History
164093642222 and Rust History 164093641663 passed both probes through each
Frontend. All four combinations recorded two signals and two updates on
their respective workflows. No further production mismatch was observed.
These are sequential retries with default deduplication and termination,
not concurrent calls or replays of an incomplete update.

## Concurrent Update-with-Start after acceptance

Use `EVALS_HELD_UPDATE=true` with the PostgreSQL terminal business-ID
matrix and default dynamic config. The opt-in eval uses a dedicated queue
and a Go SDK worker for each Frontend. Start uses FAIL so a missed
deduplication path cannot silently fall back to USE_EXISTING.

1. Wait for ACCEPTED on the initial ExecuteMultiOperation. The increment
   handler blocks on a release signal. Keep the start request ID, workflow
   ID and update ID fixed and change only the wait stage to COMPLETED.
2. Send four calls on a separate gRPC connection with automatic retries
   disabled. After all four outbound payloads, read history and require
   one acceptance for that update and no completion. Require the first
   inbound header or payload of every retry after the release signal call
   begins. This proves overlap at the client transport and leaves server
   scheduling and lock acquisition order unmeasured.
3. Each retry must report the same running execution, Started=false,
   the initial update reference and a completed counter value of one.
   Finish the workflow separately, check its result and replay against
   the closed execution. Compare all update outcomes to the single
   persisted completion and its accepted event ID. Check one execution
   row with matching current run, creator request ID, completed status
   and next event ID in disposable PostgreSQL.

The two Frontends run in sequence on each History implementation. Each
burst targets one Frontend. The creator is already accepted before the
burst and the workflow stays open until all four retries return.

[Focused run 52998572067](https://github.com/auenkr/temporal-rs/actions/runs/52998572067)
used verification commit `f136f5921` and candidate `335c45a5d`.
Go History job 164098745577 and Rust History job 164098745931 passed
through both Frontends. All four combinations passed the overlap, SQL,
single outcome and closed replay checks. No production fix was indicated.

## Concurrent accepted retries split across live Frontends

Set `EVALS_MIXED_HELD_UPDATE=true` in the disposable PostgreSQL business-ID
matrix. This selects the shared two-listener fixture instead of the sequential
Frontend replacement fixture. No error-mask or backoff override is needed.
Both listeners stay up with the same History PID. Check process binaries
and membership and run two separate workflows, first accepted through Go
and then through Rust. The SDK worker and release/finish signals use Go.

For each workflow, verify the creator peer and alternate the four retries
between Go (7233) and Rust (9233) using direct gRPC clients with retries
disabled. Check the actual peer for each reply. Require all four outbound
payloads before comparing held histories on both Frontends. Each first
response must follow the start of the release call. The evidence is client
transport overlap across both listeners, without inferring a server lock
order. Check identical update references and outcomes, a workflow result
of one, and identical closed multi-operation replies. Compare full history
by explicit run on Go and current run on Rust and apply the completed-row
SQL check above. This does not race initial creation.

[Focused run 52999955309](https://github.com/auenkr/temporal-rs/actions/runs/52999955309)
on verification commit `e5bd9968d` tested candidate `ca270085a`. Go History
164103395254 and Rust History 164103394808 passed with both creator
directions. Each of the four bursts had two retries per listener, one
persisted run, one acceptance, one completion and two matching closed
replays. No production divergence was observed.

## Initial Update-with-Start creation before acceptance

Add `EVALS_RACE_UPDATE_CREATE=true` to the mixed held-update fixture.
On a fresh workflow ID and unpolled queue, send four clones of the same
ExecuteMultiOperation request with FAIL conflict policy and ACCEPTED wait
stage. Both direct connections are warmed. Check two actual peers per
Frontend, four outbound payloads before worker start, and no first reply
until after the worker start call begins. Before enabling the worker,
read the current history through both listeners. Require identical start
and workflow-task-scheduled events with no acceptance.

Pinned Go distinguishes the creator from callers attaching to a running
update in `service/history/api/multioperation/api.go`. Only the creator
reports Started and the first execution run ID. Require three identical
attached responses with empty first execution run IDs, the same run ID,
running status, start link and accepted update response as the creator.
Then use the held-update checks above for four COMPLETED waiters, the
single outcome, both closed replays, history and PostgreSQL rows.

This is a free race. Outbound transport overlap before worker startup
does not establish the order of History locks or prove every request
reached History before its first transaction committed.

[Focused run 53001272218](https://github.com/auenkr/temporal-rs/actions/runs/53001272218)
used verification commit `516177511` and candidate `be51ae958`. Pinned Go
History job 164107827168 and Rust History job 164107826815 both passed.
Each observed one creator, three attachments, a single durable run, one
accepted and completed update and equal closed replays. The Go listener
(7233) won both races. Rust participated in both initial bursts but did
not win either. No production mismatch was observed.

## Controlled Rust creator before acceptance

Add `EVALS_UPDATE_RUST_FIRST=true` alongside `EVALS_MIXED_HELD_UPDATE=true`
and `EVALS_RACE_UPDATE_CREATE=true`. Only caller 1 (Rust port 9233) may
send initially. Both Frontends resolve the current run and must return
the same two events before the gate opens for two Go calls and one more
Rust call. All four requests are identical and still waiting for acceptance.
After all outbound payloads, resolve current again through both listeners
and compare the full histories to the original two events. Only then start
the SDK worker. Require the original Rust caller to be the sole Started
response and all three follower replies to agree. The later four completion
waiters, SQL checks and both closed replays use the same assertions as the
unrestricted fixture.

This controls which listener creates the workflow. The overlap check
covers client RPCs across worker startup and does not measure server
scheduling. Omit the Rust-first flag for the unrestricted creation race.

[Focused run 53002555563](https://github.com/auenkr/temporal-rs/actions/runs/53002555563)
used verification commit `0af15d2ae` and candidate `7816dab52`. Go History
164112125770 and Rust History 164112125239 both verified the Rust creator
on 9233, three attachments, one persisted run, one accepted and completed
update and two matching closed replays. No production changes were needed.
The earlier unrestricted results still stand.

## Concurrent distinct updates with a shared start request

Use `EVALS_MIXED_HELD_UPDATE=true` and `EVALS_DISTINCT_UPDATE_CREATE=true`
in the same PostgreSQL matrix with the Rust-first flag unset. Keep one
start request ID and FAIL conflict policy. Pinned Go
`service/history/api/multioperation/api.go` checks an existing completed
update by update ID first. On a running workflow, `canDedup` matches the
create request ID and applies a new update or attaches to an existing one.
Deduplicating the start must therefore preserve four distinct updates.

Four calls (two per listener) carry independent update IDs and unique
input tokens. Each waits for COMPLETED. The worker starts after all sends
and both listeners see the unpolled run. One caller reports Started and
three join that run. Each response must identify the requested update and
return its own token with a result prefix. Replay in reverse order through
the opposite Frontend while running and after normal workflow completion,
comparing each entire update response to its original. The handler count
must equal four. Verify each completion by ID, linked acceptance event ID
and payload against its own result. Compare full histories across listeners
and check one durable run and the current record in PostgreSQL. No delivery
order or creator is prescribed. Different start request IDs are outside
this case.

[Focused run 53003976252](https://github.com/auenkr/temporal-rs/actions/runs/53003976252)
used verification commit `f8c79e629` and candidate `ee933b502`.
Go History 164116935406 and Rust History 164116935685 both passed with
one run, four separate acceptances and completions, four isolated outcomes
and eight matching replays per job. Go Frontend won both unrestricted
races. No production divergence was observed.

## Controlled Rust creator with distinct update IDs

Combine `EVALS_MIXED_HELD_UPDATE=true`, `EVALS_DISTINCT_UPDATE_CREATE=true`
and `EVALS_UPDATE_RUST_FIRST=true`. The distinct case uses the same
creation gate directly, so `EVALS_RACE_UPDATE_CREATE` is unnecessary.
One Rust request creates the workflow while polling is disabled. Both
listeners must see the same initial two events before two Go callers and
one Rust caller may send. All four share one start request ID and have
independent update IDs and tokens. Require the original Rust caller to
report Started and all four RPCs to overlap worker startup. The prior
distinct-update assertions still apply, including reverse-order replay
of each ID through the opposite listener while running and after close.
This deliberately orders creation only. Update processing order is free.

[Focused run 53004974807](https://github.com/auenkr/temporal-rs/actions/runs/53004974807)
used verification commit `8548ef19e` targeting `840d4062b`. Pinned Go
History 164120276594 and Rust History 164120276220 both passed. In each,
port 9233 created the only run, three callers joined it, all four updates
were accepted and completed with isolated outcomes, and four running plus
four closed replays matched. This controlled result does not change the
two Go wins in unrestricted run 53003976252.

## Update-with-Start validation and partial failure

Set `EVALS_MIXED_HELD_UPDATE=true` and `EVALS_UPDATE_VALIDATION=true`
in the PostgreSQL terminal business-ID matrix. Each History implementation
runs two cases with different initial Frontends. Keep the start request
ID, update ID and FAIL conflict policy fixed across each case.

* An empty update name fails during Frontend conversion. Require outer
  InvalidArgument with MultiOperationExecutionFailure, an Aborted start
  with MultiOperationExecutionAborted detail, and InvalidArgument on the
  update. Retry through the opposite listener and compare the entire gRPC
  status. Query executions and current_executions after each attempt using
  the fresh random workflow ID to detect any partial start.
* Fix only the name. The SDK worker now validates the negative payload
  after the workflow starts. Go's workflow/update/status.go represents
  rejection as a COMPLETED stage with a failed outcome. The registry
  removes rejected updates. Check initial and opposite-listener rejection,
  the running workflow, and absence of accepted or completed update events.
* Correct the argument to 7 under the same IDs. Then restore the original
  negative argument for running and closed replay. Check a workflow result
  of 7, only one linked acceptance and completion, and one completed SQL
  run with the original start request ID.

[Focused run 53007173249](https://github.com/auenkr/temporal-rs/actions/runs/53007173249)
used verification commit `b9a320bd5` targeting `733ccd241`. Pinned Go
History 164127678901 and Rust History 164127678610 passed both Frontend
directions. Malformed requests left zero rows. Both worker rejections
left one running workflow eligible for a corrected same-ID update, which
completed once and replayed successfully in both states. No production
change was indicated. This checks sequential validation and correction,
without injecting transaction or transport failures.

## Lost Update-with-Start reply after confirmed acceptance

Set `EVALS_MIXED_HELD_UPDATE=true` and `EVALS_LOST_UPDATE_ACCEPTANCE=true`
in the disposable PostgreSQL matrix. The first RPC alone uses a temporary
loopback gRPC proxy. The proxy forwards once to the selected Frontend
and withholds the ACCEPTED response. An observer checks the upstream peer,
Started flag, update reference and stage. Before disconnecting the caller,
the opposite listener must read one matching accepted event and no completion
while the worker is blocked on release.

Stop only the proxy and require Unavailable, no response and one proxied
call. Automatic client retries are disabled. Send the original request
directly through the opposite listener without adding the observed run ID.
Require Started=false, the same run and status, equal update responses
and unchanged accepted history. The existing held-update probe then checks
four completion waiters, one handler execution, one linked persisted outcome,
one completed SQL run and equal closed replays through both listeners.

This fault is downstream of a successful Frontend response. It leaves
Frontend, History, worker and database processes running. It does not test
a server crash or an interrupted database commit.

[Focused run 53008340988](https://github.com/auenkr/temporal-rs/actions/runs/53008340988)
used verification commit `ca51c4a88` targeting `75a16cd7c`. Pinned Go
History 164131599944 and Rust History 164131600327 both passed Go-to-Rust
and Rust-to-Go recovery. All four cases observed acceptance event 5 before
loss, one successful attachment after Unavailable, one durable run, one
completion and two matching closed replays. No production change was needed.

## History replacement after acceptance and before retry

Add `EVALS_SWAP_ACCEPTED_HISTORY=true` to the mixed lost-acceptance
fixture. Run both initial History choices. In each job use a new workflow
for each row. The first row swaps to the opposite implementation and the
second swaps back.

| Initial History | First Frontend → retry | History at acceptance → retry |
| --- | --- | --- |
| Go | Go → Rust | Go → Rust |
| Go | Rust → Go | Rust → Go |
| Rust | Go → Rust | Rust → Go |
| Rust | Rust → Go | Go → Rust |

The observer confirms the accepted event while the update handler is
waiting for release. The proxy discards the response and the caller
observes Unavailable. Only then call SwapHistory. Require both listeners
to agree on History departure and rejoin, a new History PID running the
expected binary, and unchanged peers. Before retrying, read the same
history through the opposite Frontend and require equality with the
pre-loss history. The retry sends the unchanged request, including the
same start request ID and update ID. Compare its accepted update response
to the withheld response and require Started=false. Continue through the
completion waiters, linked outcome, final workflow result, closed replays
and completed PostgreSQL row checks above.

This is a controlled process replacement in an isolated Actions cluster.
The SDK worker and both Frontends stay live. A worker restart, abrupt
History crash and failure during a database commit are separate cases.

[Initial run 53009782690](https://github.com/auenkr/temporal-rs/actions/runs/53009782690)
on `5a41110e7` restored acceptance event 5 on both replacement binaries.
The full accepted update responses differed in both directions. Go included
the workflow event link and Rust omitted it. Checking only UpdateRef would
have missed this. Go's `service/history/api/updateworkflow/api.go` uses
responseLink and CreateCompletedResponse to reference the accepted event.

Rust now reads the committed acceptance ID after waiting for the lifecycle
stage and links ordinary accepted and completed responses. The registry
already restores this ID from persisted state or completed history.
Missing event IDs never produce an invented event reference. This change
does not implement callback attachment request-ID links or rejection
workflow links. Compare the original link with the actual accepted event
and retain full response equality across replacement and link equality
through completion and closed replay.

[Fixed run 53010886382](https://github.com/auenkr/temporal-rs/actions/runs/53010886382)
used verification commit `d4bfebf73` targeting `d8ebf3f83`. Go-first job
164140150048 and Rust-first job 164140149404 passed all four combinations.
Each replacement restored event 5 before retry. Each unchanged retry
attached to the original update. Each workflow returned 1 with a single
durable run, one acceptance and completion, and matching closed replays.
Go vet, Rust formatting and the locked server build passed.

## Rejected updates and callback-specific response links

Go pin `6f1263af4e13f70502187053004d4680d582e043` selects links in
`service/history/api/updateworkflow/api.go` (captureRequestIDLink,
responseLink and CreateCompletedResponse). Resolve existing request IDs
from the CHASM update attachment map first, then from legacy workflow
request IDs without attach_time, as in `service/history/workflow/util.go`.
Capture this while the workflow lease is held. A request still awaiting
acceptance may project its event type. Rejection overrides that projection.
A fresh request after completion cannot project a new attachment.

| Request | Expected response link |
| --- | --- |
| Validator rejection with or without callbacks | Workflow with reason `Update rejected`, no event |
| Original callback request | Request ID referencing UpdateAccepted |
| Later callback attachment | Request ID referencing OptionsUpdated |
| Same request ID without callbacks | Numeric acceptance event, no request reference |
| New callback request after completion | Numeric acceptance event, no request reference |
| Stage before acceptance | No link |

Use the disposable mixed PostgreSQL fixture with
`EVALS_MIXED_HELD_UPDATE=true`, `EVALS_SWAP_ACCEPTED_HISTORY=true`,
`EVALS_UPDATE_LINKS=true` and `DYNAMIC_CONFIG=config/callback-handoff.yaml`.
The public RPC under test is UpdateWorkflowExecution on a running workflow.
Check the original and attached request IDs against history on both sides
of the swap. Retry rejected requests through the other listener. Check
completed and closed replays and observe both registered HTTP paths on
127.0.0.1:18988. Production callback settings remain unchanged.

[Focused run 53012631775](https://github.com/auenkr/temporal-rs/actions/runs/53012631775)
on verification commit `af166371d` tested `3d2defa94`. Go-first job
164146000825 and Rust-first job 164146000854 passed all four handoffs.
The acceptance event was 8 or 11 depending on workflow task scheduling,
and stayed unchanged across each replacement. All four cases observed
the expected workflow, request and event links, two callback paths and
matching outcomes. The pre-acceptance stage rule and legacy fallback were
checked in source only. This test does not simulate a crash during HTTP
delivery. The original omissions were identified by source comparison.

## Pre-acceptance and legacy update links

Add `EVALS_LEGACY_UPDATE_LINKS=true` to the mixed update link fixture
and select `DYNAMIC_CONFIG=config/legacy-update-links.yaml`. Keep the
public ACCEPTED wait policy. With no SDK poller on the unique queue,
a two-second History soft timeout exposes ADMITTED without requesting
a forbidden wait stage. Send the callback request and retry its update
without callbacks. Require a matching update reference, no link, no
outcome and unchanged two-event history. Replace History while unpolled
and resend through the opposite listener. This verifies response semantics
after resubmission, not survival of an in-memory admission.

Start the SDK worker after those checks. With CHASM update registration
disabled, pinned Go's applyUpdateRequestIDAndCallbacks writes event-backed
legacy request IDs. Check the initial callback and a subsequent attachment
against their acceptance and options events. Decode executions.state as
WorkflowExecutionState and require matching event IDs and types, absent
attach_time, and zero Updates nodes in chasm_node_maps. Repeat after a
second History handoff. Complete the handler, replay with the original,
attached, callback-free and fresh requests, replace History again and
repeat. Verify closed replays and no observed HTTP callbacks.

The current pinned server generates these legacy-shaped rows via the
registration flag. No historic database snapshot or modified SQL data is
required. Each job starts two workflows with opposite initial Frontends.
Production defaults and validation guards are unchanged.

[Focused run 53014050990](https://github.com/auenkr/temporal-rs/actions/runs/53014050990)
used verification commit `56c63fac0` targeting `41af164b8`. Go-first
164150702270 and Rust-first 164150702452 passed 12 History replacements
across four workflows. All 16 ADMITTED responses lacked links and outcomes.
Each workflow recorded legacy acceptance 5 and attachment 6 with no
CHASM update nodes before or after the accepted-state handoff. Completed
and closed replay checks passed. No production divergence was observed.

## Update-with-Start in-flight byte boundary

Pin `6f1263af4e13f70502187053004d4680d582e043`. Go History
`service/history/workflow/update/registry.go` adds registry.GetSize()
and request.Size() and rejects equality with the configured limit.
The new ID is already in the registry, so count its UTF-8 bytes twice
(key and update field). An earlier unaccepted update also contributes
its serialized google.protobuf.Any including the type URL.

Use `EVALS_MIXED_HELD_UPDATE=true`, `EVALS_UPDATE_BYTE_LIMIT=true` and
`DYNAMIC_CONFIG=config/update-size-boundary.yaml` on disposable PostgreSQL.
The fixture uses an update header whose payload metadata has a nonempty
key and empty bytes value. Go emits that value's tag and zero length.
Prost omits both. Pad the header to a Go total of 512 bytes. Require
ResourceExhausted with start Aborted and update ConcurrentLimit at
namespace scope. Both executions and current_executions must remain empty
on both listeners. Remove one byte, reuse the IDs through the opposite
Frontend, and require the same successful result on replay.

[Baseline 53015577390](https://github.com/auenkr/temporal-rs/actions/runs/53015577390)
tested `691e59af9` with unchanged servers. Go History job 164155813209
passed both Frontend directions. Rust History 164155813703 created the
workflow and completed the update at 512 bytes. This isolates the gap
to History admission despite its public ExecuteMultiOperation symptom.

Rust now computes update request sizes using the existing Go-compatible
payload, header and callback helpers. Cache the Go-packed byte count with
the pending Any for later admissions, including registry resurrection.
The actual worker message, limit setting, zero-disable behavior and SQL
schema are unchanged.

[Intermediate 53016660868](https://github.com/auenkr/temporal-rs/actions/runs/53016660868)
tested `326d80b1e`. All four registry limit tests passed, including
cumulative accounting of empty metadata in an earlier pending request.
The public call then returned masked Internal. ConcurrentLimit handling
called Lease::release even for the dirty, uncommitted new run. Its dirty
state guard replaced the admission error. Match Go ApplyRequestWithLease:
retain existing waiters only if the workflow is clean. Drop an uncommitted
lease normally so no partial start is cached and the original namespace
ResourceExhausted reaches the operation result. Keep the dirty-state guard.

[Fixed run 53017647363](https://github.com/auenkr/temporal-rs/actions/runs/53017647363)
used verification commit `7f9707591` and candidate `ddaf588ad`. Rust
History job 164162707894 passed all four update limit unit tests, Rust
formatting, the locked server build and Go vet. Both Frontends matched
the pinned Go baseline at 512 and 511 bytes, including ordered per-operation
errors, empty SQL tables for the rejected ID and corrected-ID replay.
The live case targets an empty metadata value in an update header. The
pending-request unit test uses an argument payload. Cancellation timing
was not part of this validation fix.

## Update-with-Start cancellation and missing update polling

[Cancellation run 53018888582](https://github.com/auenkr/temporal-rs/actions/runs/53018888582)
passed candidate `c24e27370` through driver `c487ada65`. The
[fixture](../../evals/cmd/evals/workflow_update_cancel.go) uses Go and Rust
public listeners sharing one History implementation per job. Set
`EVALS_MIXED_HELD_UPDATE=true` and `EVALS_CANCEL_UPDATE_START=true` in
the focused disposable namespace fixture. Each listener takes a turn
issuing the request. The other observes the update and submits retries.

Cancel the waiting RPC at an observed ADMITTED stage before the worker
starts or after ACCEPTED with the handler blocked. Check the initial
history, no completion, client Canceled, unchanged poll state and a
malformed retry with ordered Aborted and InvalidArgument errors. Require
unchanged history before the corrected retry. Attach to the same run and
update, release the handler, and compare completed responses before and
after Workflow closure. Verify one acceptance, one matching completion,
one handler invocation and the completed PostgreSQL execution rows.
This tests caller cancellation on an existing run. It does not establish
that a server abandons its internal wait promptly or recover an in-memory
admission across process loss.

The first fixture checked only NotFound for an unknown update. In
[pinned Go PollWorkflowExecutionUpdate](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/history/api/pollupdate/api.go#L60)
the missing registry entry returns `update %q not found`. Both Frontends
forward this History error. [Rust History](../../rust/crates/temporal-history/src/engine/updates.rs)
returned the fixed string `Update not found`. Candidate `a3399621d` uses
the existing Go-compatible string quoting helper only on that lookup
failure. The extended fixture compares complete gRPC status protos against
the pinned service error for plain, escaped and Unicode IDs on a closed
workflow. The pre-fix difference was identified in source.

[Focused Actions 53029904350](https://github.com/auenkr/temporal-rs/actions/runs/53029904350)
tested `a3399621d` through driver `a8dcb3b68`. Go History job 164203490559
and Rust History job 164203491032 passed. Each job required four
cancellation markers and four groups of six exact missing-update errors.
All eight cancellation scenarios and 48 status comparisons passed.
The verification branch selected only the two live jobs. Formatting
and the locked Rust build passed along with Go vet and the harness build.

## Ordinary update wait cleanup

[Focused Actions 53031253273](https://github.com/auenkr/temporal-rs/actions/runs/53031253273)
passed candidate `6b3d4c833` through driver `e0057c812` on
`wip/dec31-check-update-waits`. Jobs 164207972143 and 164207972448 used
pinned Go and Rust History respectively. Each ran both public Frontends.
The shared harness prints a mixed Update-with-Start listener proof, but
[the selected case](../../evals/cmd/evals/workflow_update_wait.go) starts
the workflow separately and calls ordinary UpdateWorkflowExecution.
The driver repeats success lines with grep. Count each pairing once.

The [Actions-only probe](../../evals/scripts/update-wait-probe.py)
instruments the pending outcome branch of WaitLifecycleStage in disposable
builds before compilation. The driver sets both EVALS_MIXED_HELD_UPDATE
and EVALS_UPDATE_WAITS. Go records context.Canceled from the outcome
future. Rust records drop of the pending wait before normal return.
Rust's Promise holds a local watch receiver for the duration of that
future. The fixture rejects a normal return or an extra entry. Polls
with unspecified wait stage check state on the other listener without
creating an additional outcome wait.

Each pairing cancels while ADMITTED before starting the worker, then
again while ACCEPTED before signaling release. For each cancellation
require client Canceled, matching History exit within five seconds,
zero outstanding observed waits and an unchanged poll response. All eight
waits met those conditions. The original update completed with 1, a new
ID on the same workflow completed with 2 and the workflow returned 2
in every pairing. No production divergence was observed.

The counts apply only to the selected update's pending outcome waits.
This does not measure all server tasks, concurrent fan-out, process loss,
or cleanup of ExecuteMultiOperation itself. No production code changed.

## Multi-operation wait cleanup

From `d2f5c4ae5`, the [cancellation fixture](../../evals/cmd/evals/workflow_update_cancel.go)
uses the same [History outcome probe](../../evals/scripts/update-wait-probe.py)
as ordinary updates. The disposable verification driver enables
`EVALS_MIXED_HELD_UPDATE`, `EVALS_CANCEL_UPDATE_START` and
`EVALS_MULTI_WAITS`. Each public listener initiates ExecuteMultiOperation
with a COMPLETED wait on a new workflow. The opposite listener checks
ADMITTED before worker startup or ACCEPTED with the handler blocked.
Each barrier uses its own workflow and update ID.

Require one pending History outcome wait before canceling the client.
Within five seconds of the Canceled response require one corresponding
cancellation exit and no normal return. Check this before retry, worker
startup or handler release. The Go probe observes cancellation of the
outcome future and the Rust probe observes drop of the pending wait.
Poll state and history must survive cancellation and the malformed retry.

The corrected multi-operation retry attaches through the opposite listener.
Release the original handler and require result 1. Send a distinct ordinary
update to the same run through the first listener, release it and verify
result 2 through the other. Require workflow result 2, closed replay of
the original result, one matching acceptance and completion per ID and
one completed run in PostgreSQL. This checks cleanup of the two tested
wait stages per pairing. It does not measure concurrent waiter fan-out,
all server tasks or loss of the process before an admission is durable.

[Focused Actions 53032560974](https://github.com/auenkr/temporal-rs/actions/runs/53032560974)
tested `43d03b8b6` through driver `86a195569` on
`wip/dec31-check-multi-waits`. Pinned Go History job 164212330398
and Rust History job 164212330061 passed both stages through both
Frontend implementations. Each of eight cases recorded one canceled
wait, zero remaining observed waits before retry and outcomes 1 and 2.
The driver repeats markers with grep. These are eight distinct cases.
No production difference was observed and no runtime code changed.

## Frontend loss after admission and before acceptance

From `c21d93e8d`, the [mixed listener fixture](../../evals/cmd/evals/workflow_signal_mixed.go)
adds `EVALS_ADMITTED_FRONTEND_LOSS=true` to the multi-operation wait
probe. Existing Actions, loopback PostgreSQL and disposable database
guards apply. The worker is stopped. The other listener must observe the
same run at ADMITTED, just two history events, no acceptance or completion
and a pending History outcome waiter. Kill and reap the initiating
Frontend without canceling the client context. Require Unavailable with
no reply and a cancellation exit for the observed waiter within five
seconds. Poll the surviving listener before restarting the lost process.

Require both listeners to be healthy and agree on membership after
restart. Check executable identity, a changed PID for the lost Frontend
and stable History and surviving Frontend PIDs. The replacement polls the
same update. The survivor submits a malformed retry and then, after worker
startup, the corrected retry. Verify no history change on the invalid
retry, Started=false on the corrected response and the original update
reference. Release the handler, check result 1, then verify a distinct
update returns 2. Require one acceptance and one linked completion for
each ID, original result replay after close and a single durable run
through the existing PostgreSQL checks.

This isolates Frontend failure after an observed admission. History
retains its in-memory registry. The test does not cover History loss,
simultaneous loss of both listeners or a crash before admission.

[Focused Actions 53033809144](https://github.com/auenkr/temporal-rs/actions/runs/53033809144)
passed candidate `5987d09a5` via driver `c1e547ebd` on
`wip/dec31-check-frontend-loss`. Go History job 164216457761 retained
PID 19072 across Go Frontend 19073 → 19247 and Rust 19224 → 19283.
Rust History job 164216458125 retained PID 18961 across Go Frontend
18962 → 19128 and Rust 19112 → 19167. Each of the four losses returned
Unavailable, left zero observed pending waits before restart and passed
both outcomes, closed replay, history and execution-row checks. No
production divergence was observed.

## History loss after admission and before acceptance

[Focused Actions 53034864041](https://github.com/auenkr/temporal-rs/actions/runs/53034864041)
passed candidate `b50440056` through driver `5ac453074` on
`wip/dec31-check-history-loss`. Go-first job 164219939981 replaced
History 19428 → 19660 → 19820. Rust-first job 164219939580 used
19926 → 20157 → 20294. Each job initiated through Go then Rust Frontend,
switching History implementation on each loss. Both Frontends remained up.

Use `EVALS_ADMITTED_HISTORY_LOSS=true` with the multi-operation wait
probe and no other replacement mode. The [fixture](../../evals/cmd/evals/workflow_signal_mixed.go)
requires disposable Actions PostgreSQL. Keep the worker stopped. Both
listeners must see the same ADMITTED reference, two initial history
events and no acceptance. Require one pending outcome wait, kill and
reap History, verify the old PID is absent and wait for ring departure
before starting its replacement. All interrupted calls returned Unavailable.
The fixture also allows DeadlineExceeded at the 12-second request bound.
Transport text varies by Frontend and is not compared.

Both listeners returned NotFound for the volatile update after each
replacement. The original workflow survived. [Retrying the same request](../../evals/cmd/evals/workflow_update_cancel.go)
through the opposite listener restored the exact reference on the same
run. Cancel that new wait before worker startup. The probe subtracts one
entry for the reaped process because SIGKILL cannot emit a drop callback.
The replacement must independently record one new entry and cancellation
exit within five seconds, with no normal return. All four cases left zero
observed replacement waits. This distinguishes process death from cleanup
by a running server.

The malformed retry left history unchanged. Corrected retries returned
Started=false, original outcome 1 and matching replay after close. A
distinct later update returned 2. Each ID had exactly one acceptance and
one linked completion, with workflow result 2 and one completed PostgreSQL
run. This covers loss before acceptance with no worker delivery. It does
not establish exactly-once external side effects or failure before admission.
No production code or guard changed.

## History failure before update admission

From `b14d61170`, the [Actions-only probe](../../evals/scripts/update-wait-probe.py)
adds an opt-in hold immediately before Go UpdateRegistry.FindOrCreate
and Rust Registry::find_or_create. Set `EVALS_BEFORE_ADMISSION=true`
with the mixed held-update cancellation and waiter flags. The runner
arms one generated update ID. Only the matching call writes the marker
inside History and blocks with the workflow lease held. The
[fixture](../../evals/cmd/evals/workflow_before_admission.go) waits for
that ID before killing History, verifies process exit and disarms the
hold. The original RPC has a 12-second bound. The replacement starts
only after that call ends and the old member departs.

The worker remains stopped. Both Frontends must report the workflow
missing after the handoff. Require zero executions and current executions
for the generated workflow ID and no outcome wait entry for the update.
The opposite Frontend resends the same request with unchanged workflow,
start request and update IDs. Only this retry should reach ADMITTED.
Cancel its pending completion wait and require History to exit the wait
within five seconds before starting the worker. Check unchanged state
on malformed retry and attachment to the same run on corrected retry.

This case intentionally omits the distinct second update used in the
post-admission tests. Require workflow result 1, a single matching
acceptance and linked completion, identical outcome on replay after
closure and one completed PostgreSQL execution with the original start
request ID. For this update ID every pending outcome wait entry must have
a cancellation or normal return, including exactly one cancellation.
This is evidence for the selected wait path and durable workflow history.
It does not measure unrelated server tasks or external side effects.

[Focused Actions 53036206479](https://github.com/auenkr/temporal-rs/actions/runs/53036206479)
passed candidate `dfae2c256` using driver `a3cdc9c56` on
`wip/dec31-check-before-admit`. Job 164224390564 replaced Go → Rust
→ Go History. Job 164224390371 replaced Rust → Go → Rust History.
Both initiated through Go and then Rust Frontend with retries through
the opposite listener. All four interrupted calls returned Unavailable.
Each case had zero initial rows and no initial wait. After retry each
had one durable completion and two outcome wait entries balanced by one
cancellation and one normal return. The driver echoes the same markers
with grep. No production difference was observed or runtime fix needed.

## Concurrent retries after History replacement

Enable `EVALS_PAIRED_RETRY=true` with the pre-admission fixture. After
the failed call, the opposite Frontend retries first. Once History
records its pending outcome wait, the original Frontend sends the same
request with identical workflow, start request and update IDs. Require
two simultaneous pending waits before cancelling the first retry.
Require Canceled at that listener and one History cancellation within
five seconds. Keep the worker stopped until the history and admission
are checked. At acceptance the other call must still be waiting.

Use the surviving RPC itself for the completion result after release.
Compare it with replay through the cancelled listener after closure.
Require one linked acceptance/completion pair, workflow result 1, one
completed SQL execution and exactly two observed waits with one cancel
and one normal return. This controls attachment order after replacement.
It does not cover a crash while both waits are active, a free creation
race, or cleanup of tasks outside the instrumented History outcome wait.

[Focused Actions 53037343498](https://github.com/auenkr/temporal-rs/actions/runs/53037343498)
passed candidate `45a2f0081` with driver `ce7425db8` on
`wip/dec31-check-paired-wait`. Jobs 164228151599 (Go → Rust → Go)
and 164228151310 (Rust → Go → Rust) each covered both initiating
Frontends. All four cases reported two concurrent waits, one cancellation,
one completion and zero pending waits. Count each marker once because
the driver also prints grep matches. No runtime divergence was observed
against Go `6f1263af4`. Production code is unchanged.

## Update-with-Start conflicts with missing start IDs

Two different omissions matter. For an empty public StartWorkflow
request ID inside ExecuteMultiOperation, pinned Go calls
prepareStartWorkflowRequest and generates a UUID. The direct History
missing-ID validation result does not describe this public API.
With EVALS_MIXED_HELD_UPDATE and EVALS_LEGACY_START_CONFLICT enabled,
create a held update under FAIL through each Frontend. While accepted,
send a new update ID through each listener with both an empty and a fresh
start request ID. Require matching complete gRPC statuses for the same
run, AlreadyExists with the original start UUID, run and first run IDs,
and a typed Aborted sibling. Check the returned create ID against the
completed current row. Concurrent retries with the original update ID
and no start ID attach to the held update. Require one acceptance, one
linked completion, result 1 and matching closed replay on both listeners.

[Public empty-ID control](https://github.com/auenkr/temporal-rs/actions/runs/53038662932)
passed candidate `10ec1613a` with driver `d65870efc`. Both live History
owners and both Frontend creators passed all 16 conflict calls across
four workflows. No Frontend change was needed.

For an older serialized execution state, enable EVALS_LEGACY_START_MAP
as well and run evals/scripts/legacy-start-map.py before building on
Actions. Both serializers omit only the start entry from a copy for
fixture IDs prefixed with eval-legacy-. Readers are unchanged. The
fixture decodes the current row before the calls to require the original
create ID and absent map key. This simulates legacy bytes on the pinned
schema, without running an older server or changing SQL.

[Legacy map control](https://github.com/auenkr/temporal-rs/actions/runs/53038958522)
passed candidate `46a33f748` with driver `ed3ecbe35`. Four live workflows
had the verified missing entry, 16 matching conflict calls and one
completion each. The original History owner remained up in this control.

[Legacy handoffs](https://github.com/auenkr/temporal-rs/actions/runs/53039864883)
passed the same candidate with driver `a6e53eded` and
EVALS_SWAP_ACCEPTED_HISTORY. Drop the acceptance reply, replace only
History and reattach through the opposite Frontend before comparing
conflicts. Two Go → Rust and two Rust → Go replacements retained
the omitted entry on disk. All 16 conflict calls returned the original
start ID. Each workflow completed once with two matching closed replays.

These public checks exercise a running workflow under FAIL. They do
not force a storage-level creation race. The persistence owner's
[PostgreSQL creation matrix](https://github.com/auenkr/temporal-rs/actions/runs/53038626118)
covers the separate conflict decoder at `56aa4ec4c`. That change was
absent from these Frontend runs. Keep the decoder fix independent.
No SQL, schema, production defaults or guards changed in this branch.
