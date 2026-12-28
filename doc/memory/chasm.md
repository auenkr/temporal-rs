# CHASM (`temporal-chasm`)

Port of `go/chasm/*.go`; `service/history/hsm` follows in the same crate.
`transition_history.rs` belongs to M6. Status: design; see "Steps" for what exists.

Go gives every new workflow a CHASM root node by default, so history cannot load
a run written by Go without this crate.

## Persisted format

- **Paths.** Names are joined with `$`; `#` stands before the last segment if the
  parent is a collection. `\` escapes `\`, `$` and every character up to `#`. An
  empty name, a trailing escape and U+FFFD are errors. The root path is `""`.
- **Type IDs.** Farm fingerprint32 of `library.name`. 0 is reserved and a
  collision is a registration error. Names match `^[A-Za-z_][A-Za-z0-9_]*$`.
- **Reserved nodes.** `__chasm` is a reserved prefix. `__chasm_requestIDs` is a
  data node below the root.
- **No nodes at all** means a workflow root, which is synthesized on load.
- **Blobs.** A nil message is a Proto3 blob without data; a missing or empty blob
  decodes to the zero message. An empty collection has no node.
- **Immediate tasks** carry Go's zero time as scheduled time, not a missing field.
- **Task status** belongs to one cluster: it is reset in replicated snapshots and
  kept by merging when a mutation carries the same task.
- **References.** The root's reference has no initial versioned transition. A Nexus
  callback token is raw URL base64 of `NexusOperationCompletion`, or of a bare
  `ChasmComponentRef` in the old form. Both must be accepted.

## Rust design

Go finds fields, collections and parents by reflection and compares the struct
with the tree when a transaction closes. Rust changes the tree directly.

| Go | Rust | Reason |
|----|------|--------|
| Node pointers | Map of nodes with IDs that are never reused | No cycles; an old handle is an error, not another node |
| Component struct with `Field`, `Map`, `ParentPtr` | Marker type with `type Data` (a protobuf message) and a constant list of fields | No reflection and no derive macro |
| Methods on the component | Associated functions taking a context and `Handle<Self>` | Data stays in the tree, borrowed through the context |
| `syncSubComponents`, deferred pointers | Not needed: children are created, replaced and removed through the context | The structure is always current |
| `ParentPtr[Interface]` | The registry maps (component type, `dyn Trait`) to an implementation | Libraries stay independent |
| Task handlers found by Go type | `PureTaskHandler`, `SideEffectTaskHandler` with `type Component` and `type Task`, found by `TypeId` | Checked at compile time |
| `NodeBackend` kept in the tree | `&mut dyn NodeBackend` passed to each call | Mutable state owns the tree and is the backend |
| Panics in `Get` | `Result` | A damaged tree must not stop the process |

### Which nodes count as changed

The same nodes as in Go, because the set of written nodes is visible to other
clusters: each written node gets a new `LastUpdateVersionedTransition`, which
replication and task references compare. A Go cluster may also keep a stale
hydrated parent if a write is missing (see `history.enableCHASMSkipPersistence`).

- Getting a component or data node through a `MutableContext` marks it, even if
  the caller only reads it: by reference, as a field, as an item of a collection,
  as the target of a pointer, or as the parent (`prepareComponentValue`,
  `prepareDataValue` in `tree.go`).
- `data_mut` marks as well. Checking whether a field or key exists does not.
- Getting a node through a `Context` never marks it.
- Creating or removing items changes the collection node as `syncSubComponents`
  does.

A marked node is written even if its data is the same. Two settings, both off by
default, change that:

- `history.enableCHASMSkipPersistence`: a marked node keeps its old transition and
  is not written if its bytes are the same, it was persisted before, and it has no
  new side effects in this transaction.
- `history.enableCHASMSkipCleanUpdates`: the engine calls `close_if_clean`, which
  ends a transaction without a write if no node changed.
- `history.verifyCHASMSkipCleanUpdates`: a check for the previous one, over which it
  takes precedence. The engine calls `close_if_clean(true)` and then writes anyway.
  It must log an error ("CHASM transaction judged clean has changes to persist") if
  a transaction that was judged clean has something to persist.

The engine must not call `close_if_clean` for workflows, or if mutable state has
other changes or tasks. When a workflow closes, mutable state marks the whole tree
as changed if `enableCHASMSkipPersistence` is on, or if there are Nexus operations.

Both compare encoded bytes. Go and prost can encode the same data differently, for
example the order of map entries, so Rust may write a node that Go would skip.
That is the safe side. Never replace this with a looser comparison.

The comparison with Go checks, for each transaction and with each setting on and
off, the exact updated and deleted paths and their versioned transitions. It also
compares tasks, calls to the backend and a passive cluster that applies each
mutation: `evals/chasm/live_tree_test.go.txt` and `live/tests.rs` run the same steps,
so change both. Go numbers the new tasks of siblings in random order. The steps add
tasks to one branch per transaction, so nothing has to be left out.

Node types that are not registered are written back unchanged. Using one is an
error, as in Go, so runs with callbacks or Nexus operations are refused until
those libraries are ported.

All methods are synchronous. After an error the caller drops mutable state.

## Close of a transaction

`prepare_close`, before mutable state builds its mutation:
1. Refuse on a passive cluster if a speculative transition is pending.
2. Run immediate pure tasks.
3. Update execution state from the root's lifecycle (not for workflows).
4. Generate a visibility task if search attributes, memo or lifecycle changed.
5. Serialize changed nodes with the new versioned transition.
6. Drop tasks that are no longer valid; add new ones, numbered across the tree.

`finish_close`: serialize again, record principals, create physical tasks (all
side effect tasks, but only the earliest pure task of the tree), and return the
updated nodes and deleted paths.

## Steps

1. Path encoding, references, callback token, registry, tree with load, close,
   snapshot and replication, request IDs, visibility, workflow root with signals.
2. Pure and side effect task execution, speculative transitions, time skipping,
   `close_if_clean`, engine.
3. HSM.

Proof: ports of Go's tree tests, and trees written by one side, changed by the
other and compared, including the calls to the backend. All registered type IDs
are compared as well.

## Request ID data

`request_ids.rs` implements the payload operations from Go's request_ids.go.
Tree integration remains open. Restrict access to the root, preserve the
reserved child during structure sync, and dirty it only after successful
attach. The Go implementation only replaces an expired duplicate or trims
on overflow despite the proto comment suggesting an expiry sweep.
CHASM interop overlays a Go suite method from evals/chasm without editing
the submodule and compares decoded maps because protobuf map order varies.

`registry.rs` indexes persisted names and IDs, with separate task and
component namespaces and ascending numeric iteration. Only component ID
zero is reserved by Go's registry. The overlay exports the test library and
CoreLibrary registrations from TestNodeSuite. Rust type binding, library
registration, handlers and context value checks remain open.

## Tree snapshots

Recovered the original backend, component and task definitions in
worker/chasm-tree at 87622ca. The backend is exported. Component and task
definitions still need Context, MutableContext and SearchAttribute binding.
NodesSnapshot operates on already persisted nodes. Partitioned snapshots
filter each node independently by its last transition, then extract physical
statuses without modifying the source. Restore by position only on a final
local snapshot. Replication mutations require task identity matching instead.
The Go overlay supplies live and clean WorkflowMutableState messages plus
ChasmLocalState from the same Go tree to check the split and round trip.

For replication, compare side effects by versioned transition and offset.
Pure tasks compare scheduled time first. Equal keys reuse local data and
status, while inserts clear incoming statuses. The overlay compares Go
applyUpdates against Rust after an insertion, removal, and reschedule.
Persisted-node mutation does not yet maintain visibility or runtime caches.

NodesSnapshot now reads and writes the reserved root child via Stored so
unknown request-ID payload fields survive. attach_request_id takes the
transaction transition and returns a child-only delta. The Go fixture
compares the complete node produced by CloseTransaction. A future mutable
context should stage these updates until the enclosing transaction commits.

## Live tree

`live.rs` is the tree that components change: `live/close.rs` closes transactions,
`live/tasks.rs` has logical and physical tasks, `live/replication.rs` applies changes
of other clusters. `context.rs`, `component.rs`, `task.rs` and `registry.rs` are what
libraries use. `tree.rs` is the older code for persisted nodes only.

Differences from Go that are not visible in what is persisted:
- Children are created and deleted at once. `sync` only drops empty collections and
  fields that a component no longer declares.
- A node that was updated and then deleted is only in `Mutation::deleted`.
- A node whose parent is missing is an error on load.
- Replication does not have to forget decoded ancestors: a component does not contain
  its children.
- A panic of a handler is not turned into an error.
- A pure task that stays valid after it ran is an internal error if
  `history.chasmDLQScheduledPureTaskOnValidation` is on. The queues must treat it as
  terminal, like Go's `TaskNotInvalidated`.
- The metric for the number of tasks does not depend on the type of the component.

Not ported: ephemeral components, speculative transitions, memory timers, time
skipping, request links and user metadata, running side effect tasks, values and
execution info in contexts, context metadata, and the mapper for search attribute
aliases and business ID aliases. Nothing implements `NodeBackend` yet, so no service
uses the live tree.

### Callback library

`callback.rs` ports `go/chasm/lib/callback` on the live tree: the state machine, the
`invoke` and `backoff` tasks, API conversions, attaching callbacks to a component, and
scheduling them when it closes. A component that owns callbacks implements `Holder`.
Executing `callback.invoke` (HTTP, internal and Nexus handler deliveries), request links,
`ToAPICallbackInfo` and metrics are not ported. No service uses the live tree yet. The
callback delivery of History on `worker/m6-callback-delivery` is older code that changes
persisted nodes directly and refuses every tree shape it does not know.

### Nexus operation library

`nexus_operation.rs` ports `go/chasm/lib/nexusoperation` on the live tree: `operation` and
`cancellation` with their transitions and all seven tasks, results of attempts,
asynchronous completions, cancel requests, termination, search attributes, callbacks of
standalone operations, and the poll response. A component that owns operations implements
`OperationStore` and is registered with `ComponentType::implements`. `transition.rs` has what
the state machines share.

Go reads the workflow type through the mutable context when it records metrics of a started
or closed operation. That marks the parent as changed, so `touch_store` does the same without
the metrics. A failure of an attempt is stored as `last_attempt_failure`, any other as `Outcome`.

`evals/chasm/nexus_operation_test.go.txt` records every transaction of 12 scenarios with
the operation at the root (with visibility, with a callback, for the system endpoint) or
below a store. `nexus_operation::tests::go_transactions` compares them. The store has no
terminated scenario, as Go's test store ignores termination.

Not ported: sending start and cancel requests (`Execute` of `invocation` and
`cancellation`), loading their arguments, the RPC service, the describe response, links of
start requests (refused with UNIMPLEMENTED), completions for callbacks, and metrics.

### Workflow library

`workflow.rs` ports the components of `go/chasm/lib/workflow` on the live tree: the root of
workflows with callbacks, Nexus operations, updates with callbacks, and request IDs of
signals. The mutable state owns the status of a workflow; the root only reports it.
`workflow/nexus.rs` has the nine events of Nexus operations: applying them, reapplying them
from another branch, and adding them for the results of operations.

A component reaches the history through `MutableContext::workflow`, which needs a backend
that implements `WorkflowBackend` (Go's `MSPointer`). `NodeBackend::workflow` returns it.

`evals/chasm/workflow_test.go.txt` records every transaction and the events that it adds.
`workflow::tests::go_transactions` compares them. The fixtures of the component libraries
share the recorder `evals/chasm/record.go.txt`, which the overlay of `chasm.yml` puts into the
package `chasm/lib/rusttest`.

Not ported: the commands that schedule and cancel operations, loading the arguments of an
operation from its scheduled event, completions for callbacks, the Nexus service of the
system endpoint, and time skipping settings. History does not use the library yet.

Run 51574290997 panicked in the pinned Go nexusrpc.newUnexpectedResponseError
when a 201 JSON body was literal null. Decoding into **Failure succeeds with
a nil pointer which Go dereferences. Compare a null token inside a running
operation instead. Literal null has no Go outcome to compare.

CompletionHTTPClient applies the shared Nexus payload serializer before
callback headers. Keep Content-Length under transport control. For non-2xx
responses, bestEffortHandlerErrorFromResponse gives structured handler
failures priority over HTTP status. A legacy retry override applies only
to a recognized status. Redirects remain terminal. Rust buffers only error
responses, up to the Nexus body limit.

Run 51575439311 recorded the Go tree successfully. Only the two 1500 ms
minimum-timeout cases differed. The Go recorder rounded remaining time
up to whole seconds, incorrectly producing 2000 ms. All timeouts that
reach the transport are multiples of 500 ms, so restore that grid.

Go GetNexusCompletion takes only the first successful payload, even if
the workflow supplied several. The start header uses HTTP date and the
close header uses protobuf JSON timestamp precision. Link to event 1
unless the request ID belongs to WorkflowExecutionOptionsUpdated, in
which case use a request reference so buffered events work.

### Callback handoff verification

- Actions 51576134276 passed 46 CHASM and 22 Nexus tests including the
  recorded Go completion retry decisions. Client interop 51575777752 passed.
- Actions 51576346431 passed callback_multi ten times per configuration
  (90 iterations). Go created the workflow. The current History owner
  delivered two callbacks, one receiver requested a retry, and Go resumed
  the persisted timer without redelivering the successful sibling.
  The receiver checks both times and the workflow link. A manual selection
  runs after the standard matrix. Use iterations=1 for a shorter smoke run.
- Full CI 51583711595 passed at 5d81bf25 with History 322ae5ed. The prior
  all-Go queue_executors baseline exceeded the 45-second deletion deadline.
  Focused callback runs select callback-retry.yaml independently of matrix.yaml.

When merging M6 workflow task completion, keep prepare_callback_workflow_task
before persistence at both start and completion. Preserve the CHASM callback
and HSM cleanup in transaction.rs, including buffered-event handling.

### Standalone Nexus suite timing versus callback delivery

The standalone Nexus functional suite exercises a different path from
the Go-created workflow handoff in callback_multi. In 51587864664 the
parent's testcontext expired after 90 seconds. The parent was active for
0.01 seconds, its longest child for 1.03 seconds. Adjacent UTC service
logs show about 34 seconds waiting for parallel children and another
74 seconds for the nested RejectNonNexusCallbacks cases. Cleanup at
testcontext/context.go:310 reports the deadline after the children finish.

M4 repeated the loaded control in 51595220548. The parent failed three
times on Rust and zero times on Go. With the same binaries, deadlines and
cases, a separate invocation in 51595519075 passed the parent three times
on each side and all 14 callback leaves. The overall comparison still
failed on 13 metric and trace assertions. The split isolates scheduling
contention and does not establish metric or trace parity.

## Callback retries with rounded shard timer keys

A physical timer key can follow its logical CHASM deadline. The shard adds
a millisecond and truncates to millisecond precision, and its queue cursor
can move the key farther ahead. Compare full timestamps. Reject a key
earlier than the first pending deadline, and separately require that the
deadline has arrived. Replaying a consumed key must leave state unchanged.

On 4717b8c8 the rounded-key handoff control failed in Actions 51608692091.
On 20650370 the same-owner callback_timer control in 51608852139 passed
on Go but Rust skipped the retry for the entire 15-second observation
window. Its physical key was 506.711 microseconds after the deadline.
Switching to Go before the retry falls due can hide this failure.

With d1bf4a16, 51609020844 passed all four handoff tests including stale,
early, rounded and repeated keys. In 51609015904 callback_timer passed
16/16 across eight configurations with the original owner persisting
success before Go takeover.

## Workflow start registration

The callback_start scenario starts the run on the selected History owner.
In control 51630080143 the all-Go baseline and Rust Frontend with Go History
passed, then Rust History rejected the start with "completion callbacks of
a workflow". The older handoff scenarios start on Go and miss this case.

For a fresh CHASM workflow, convert every HTTP Nexus callback before
publishing the tree. Use the start event timestamp and the original request
ID for every child. Go deliberately reuses this ID for workflow callbacks.
The map key is the request ID, a hyphen and the zero-based index. Encode the
path with the collection separator. The root records the count and combined
encoded size of the API callbacks, including headers and links. Standby
children have no tasks. Publish the collection and children in the same
transaction as the workflow root. After restart, a successful close
schedules independent deliveries. The comparison checks one retry and one
successful sibling, transfers the retry to Go and reloads both outcomes.

History owns HTTP invocation and backoff. These callbacks require no
temporal-worker registration. The scheduler MigrateScheduleToChasm
activity uses the scheduler service on History through HistoryMigrationTarget.
Shared polling stays guarded while other worker registrations are incomplete. HSM fallback when CHASM callbacks are
disabled, NexusHandler registration, subsequent attachment, update
callbacks and non-successful workflow closes still need coverage.

On 70df9760 the live registration comparison passed all eight configurations
in 51631609995. History CHASM handoff 51630523733 and Worker components
51630524506 also passed.

## Incoming asynchronous Nexus completion through History

CompleteNexusOperation targets an HSM operation under a workflow. Frontend
decodes the HTTP token. History chooses the workflow shard from the token
and passes the request ID, state machine reference, operation token, start
time, links and outcome to the existing completion engine. A completion
that beats its start response supplies the timestamp and workflow links
for a fabricated start. A previously recorded start keeps its own token.
The terminal event must occur exactly once.

Keep the current-run fallback for resets. Only after that lookup fails
does a stale reference become NotFound at the RPC boundary. In 51656683427
the first Rust write succeeded but its duplicate returned Internal because
the completed child was no longer present. For a modern nexus.OperationError
use the encoded state and honor unwrap-error. For a legacy failure use the
RPC state and keep the supplied failure as the cause.

Use nexus_completion in evals.yml with iterations=1. StartNexusCompletion
creates a Go workflow and obtains a real callback token from the Nexus
worker. A retryable handler error leaves the early case eligible for a
fabricated start. Control 51656321580 passed on Go and reached Unimplemented
on Rust History. On b1ea9d6f, 51658568818 passed all eight configurations.
Go reloaded 24 histories covering early success, ordinary failure and
wrapped cancellation. Each case rejected malformed failure details, empty
and wrong request IDs and a duplicate completion. The early case checked
the start timestamp, token, workflow link and completed payload.

This scenario calls History directly. Incoming HTTP routing is covered
separately by Frontend. CompleteNexusOperationChasm uses a component ref
and a different RPC. Rust scheduling and cancellation commands, the reset
fallback with a real successor, and terminal metrics need separate checks.

The NotFound text reaches the incoming HTTP error body. In M5 integration
51659795693 both services returned HTTP 404 for a duplicate, but a generic
"operation not found" lost the machine type and ID. Keep the engine's
stale-reference message for a removed machine. An empty or mismatched
request ID still returns the generic operation-not-found error.

The corrected response in 3184f1be passed direct History comparison
51660537374 with 24 terminal histories. M5 integration 6e07277f passed
51660546300 after replacing both Frontend and History, including exact
HTTP duplicate responses, all three outcomes and persisted events.

## Workflow Nexus completion using CHASM references

Use nexus_chasm in evals.yml. Both nexusoperation.enableChasmWorkflowOperations
and nexusoperation.chasmWorkflowOperationsRolloutPercent=100 are required
on the scheduling Go History host. StartNexusCompletion reads the actual
token from the Nexus worker. CompletionTarget resolves the execution
from either the HSM fields or the serialized component ref.

CompleteNexusOperationChasm already receives Temporal failures. Resolve
the component at its initial transition, then invoke handle_completion
with progress intent under the workflow lease. Only a pre-handler
NotFound with a nonempty request ID permits trying the current run after
reset. Never retry against another run after an operation ID mismatch.
Commit the terminal event, workflow task, CHASM mutation and deletion
tombstones together. A duplicate finds no child. Go enriches NotFound
with the archetype display name and business ID.

Control 51665836421 reached Unimplemented on Rust. Run 51666446388 passed
the event comparisons but Rust said "component not found". M5 HTTP
51666568174 caught the body mismatch. On 176e76c6, 51667335762 verified
24 exact duplicate messages and terminal histories across eight service
configurations, including early success with a workflow link, failure
and cancellation. HTTP passed with Go History in 51666980473 and with
both Rust services at a81e046e in 51667408069.

This implementation handles operations under a workflow. The standalone
root requires a separate execution lifecycle, visibility and retention.
New sibling side effects fail before persistence. Real reset successors,
multiple simultaneous operations and cross-cluster replication still
need live comparisons.

## Standalone Nexus completion

The standalone extension on worker/m1-chasm-standalone handles an
operation root separately from a child under a workflow. The root keeps
its terminal state and its outcome. Acquire the operation archetype,
persist with UpdateCurrent, and use the root archetype for retention.
Do not retry against a different run of that operation. The tree closes
the execution and produces visibility tasks. Pass its physical tasks to
the corresponding queues with the registered task group.

In nexus_standalone the Go Frontend and Go History issue a real token
and wait for STARTED. The selected History owner handles the raw RPC.
Go then reloads the outcome using both the explicit run and the current
pointer. Control 51669200682 passed on Go and reached Unimplemented on
the workflow-only Rust build. At eac93ec9 run 51669697036 passed all
eight configurations and 24 terminal outcomes. Wrong request IDs gave
NotFound. Duplicate attempts returned FailedPrecondition with the prior
state Succeeded, Failed or Canceled, matching Go. A workflow operation
instead returns NotFound after removal.

The comparison covers completion and Go rereads. It does not establish
Rust standalone start, describe or poll support, visibility indexing,
execution of standalone callback tasks, or eventual retention deletion.

## Combined CHASM completion and standalone visibility

The merge at 48353f37 preserves 5811b892 and incorporates 30f1133a.
Actions 51675838700 verified workflow CHASM and 51675842696 verified
standalone CHASM across eight configurations each. Both checked 24
terminal outcomes, duplicate responses and fresh Go reads. M5's HTTP
integration d9066e7c passed HSM 51676500344 and 51676500378 and CHASM
51676500334 and 51676500428. Both Frontends returned 404 for a removed
workflow child and 400 for a duplicate against a closed standalone root.

The visibility follow-up 25349531 loads the operation archetype under
its exact run lease and validates core.visTask against the persisted
component and task transitions. Use the operation's registered fields,
namespace custom search attribute aliases and the decimal archetype ID
in TemporalNamespaceDivision. A closed operation reads close_time from
execution info, since it has no workflow close event. Release the lease
before writing the visibility store.

Run nexus_visibility to query ListNexusOperationExecutions through Go
Frontend while the selected History still owns the run. Switching back
to Go first could hide a missing Rust queue write. Run 51676586076
checked 24 terminal rows including status, identity, endpoint, service,
operation, schedule time and close time, then checked the Go rereads.
The test does not cover custom search attributes or arbitrary memo.
The standalone operation creates visibility with an empty memo.

## Standalone outbound completion callbacks

At e9a7cefb, nexus_delivery run 51677018838 passed eight configurations.
Go attached an external Nexus callback at start. The selected History
completed the operation and delivered its result, failure or cancellation.
The receiver returned 503 on the first success delivery and 200 on retry.
It saw 32 requests across 24 operations. Go reread SUCCEEDED with two
attempts on each success and one on each failure and cancellation.

Use the standalone archetype for the outbound and pure timer leases.
Read the operation outcome and scheduled time from the root, and take
the close time from execution info. The link identifies the operation
and run. Send the Nexus failure cause in the body with the failed or
canceled state. Validate the logical task and attempt before HTTP and
again before saving the result. Persist with IgnoreCurrent so a closed
run cannot move the current pointer. Backoff is a detached callback
task. Reject a physical key earlier than the first logical deadline,
but allow queue rounding forward and check the clock before dispatch.

The live case exercises a single external callback per operation.
Handler callbacks, concurrent sibling delivery and recovery while a
request is in flight still need separate comparisons. Running operation
timeouts are outside the closed-root callback timer path.

## V1 scheduler handoff into CHASM

The scheduler service runs on History. The generated client in temporal-client
already routes CreateFromMigrationState by the namespace ID and
state.scheduler_state.schedule_id. Use the registered namespace to check
the migration before dispatch. The live rollout switch must still allow it.
Backfills defer migration, and the running workflow gate applies to automatic
selection. The local activity and SDK activity share those checks and
service error handling. AlreadyExists means the previous write won. An
Unavailable sentinel keeps the workflow alive to retry on a later wake-up.

The isolated takeover test starts a paused V1 schedule on Go, sends
migrate-to-chasm through the official Rust SDK connection, and switches
the worker that records the local activity. It reads the state through
the Go History scheduler service. A second V1 execution targets the same
business ID with different notes to check that the first write survives.
The direct Go test client must restore service errors from gRPC status so
the production activity can distinguish AlreadyExists from Unavailable.

See the History reservation slice below for SchedulerService coverage.
The live handoff uses Go History, with dedicated worker queues. It does
not establish general shared polling, reverse migration or takeover with
running workflows.

Worker compatibility 51711765827 on 24d3658a passed initial and duplicate
migration on both workers and the SDK namespace, backfill and sentinel
error comparisons. The first fixture in 51709008800 omitted generator and
invoker state. Both workers got Internal because Go History constructs the
candidate before checking the sentinel. Build the request with Go's
LegacyToCreateFromMigrationStateRequest to reach the collision and check
the retryable serviceerror.Unavailable result. The three-host routing
test also passed in job 159853580348. It checks 30 nested schedule IDs,
which the single-host handoff cannot distinguish.

## History scheduler reservations

Rust History registers SchedulerService on the existing History endpoint.
CreateSentinel reserves the schedule ID under the scheduler archetype.
The current-run lock protects the decision and the run lock protects
the tree. Record the prefixed request ID, schedule info, EventLog child
and scheduler.idle task together. A duplicate reservation must not move
the deadline. The idle task is due 15 minutes after creation. On expiry,
close the sentinel, persist the event log and schedule retention. A new
reservation after closure uses a conditional current-run replacement.

CreateFromMigrationState distinguishes a running sentinel (Unavailable,
the V1 workflow must keep running) from a running real schedule
(AlreadyExists, the migration activity already succeeded). A mismatch
between the outer and nested namespace IDs is InvalidArgument.
DescribeSchedule hides sentinels behind the scheduler NotFound response.
The scheduler_sentinel eval creates the real schedule and one reservation
on Go, reserves another ID on the selected History owner, then restarts
Go History for conflict checks and a read of the original real schedule.

At the reservation checkpoint fresh migration returned Unimplemented.
See the paused migration section below for the current creation boundary.
Rust does not yet describe or update real
schedules, create them through CreateSchedule or migrate them back to V1.
The expiry test advances the CHASM test clock across the deadline. The
live comparison does not wait 15 minutes or verify retention deletion.
Shared worker polling remains guarded.

At 612fe982, Actions 51720463755 passed all eight scheduler_sentinel
comparisons, including four Rust History handoffs back to Go. CI
51720428153 passed all 176 comparisons and the idle deadline reload
test. Nexus delivery 51721787746 passed all eight comparisons after
extracting the shared History CHASM persistence backend.

## Paused generator handoff

Go still runs scheduler.generate on a paused schedule. It advances the
action cursor to the end of the skipped range, advances the independent
task watermark and computes future actions. A paused tick must never
buffer the skipped starts. Use the namespace ID and schedule ID joined
with a hyphen for jitter. Compute from the latest of now, the action
cursor and the update time. The next wake must be strictly later than
both watermarks even after a clock rollback. The History physical timer
is only a wakeup. Compare its visibility with the first logical task
before processing the tree so an older duplicate cannot consume a
later tick.

At 263fd340 the scheduler_generator comparison (Actions 51726939833)
passed all eight service combinations. Go migrated a paused five-second
interval schedule. PostgreSQL reads checked both watermarks, the ten
future actions and one logical timer at the first action. Each owner
advanced the generator before and after restart. Go then advanced it
again and described a paused schedule with zero actions. Four cases
used Rust History for both middle steps. The CHASM test in job
159906446889 reloaded the persisted nodes and replayed the same due
time after each of two ticks. The live comparison does not inject a
duplicate physical queue row.

Only paused schedules with an empty start buffer and no backfill or
migration in progress are supported here. Invoker registration lets
History load Go trees. It does not implement workflow starts, cancellation
or termination. Keep migration with pending work guarded until startup
callback reconciliation and dispatch work together. Go starts
the invoker as well as the generator because a migrated buffered action
can already be behind the generator cursor. The live comparison covers
a fixed interval, not jitter, calendar exclusions or clock rollback.

The same revision passed all 176 comparisons in CI 51726862611 and all
eight scheduler_sentinel regressions in 51728853375.

## Scheduler invoker result replay

The request ID selects an outstanding start. Its persisted RunId is the
deduplication boundary. When a tracked start already has a run, replay
must preserve the original run, timestamp, callback flag and ActionCount.
ALLOW_ALL starts leave the invoker immediately. Their recent action is
stored on the scheduler, sorted by actual start time and capped at ten.
A repeated result with no matching entry cannot resurrect a start.
Increment ActionCount only for newly recorded runs. Use the latest new
start to advance LastEventTime without moving it backwards.

The CHASM interop overlay uses Go's RecordExecuteResult and
RecordStartOnlyActions on one tracked and twelve start-only successes.
Rust records the same batch, closes the tree, reloads the persisted
nodes, replays the batch and compares both scheduler and invoker
messages with Go. Go then replays the responses against Rust's output.
This verifies the state transition independently of the RPC dispatcher.

The live scheduler_invoker comparison seeds one retained completion on
Go. After each owner advances the paused generator, read the PostgreSQL
Invoker node and compare its full protobuf with the original. After
restart and Go takeover, DescribeSchedule must report the original
completed run once, no running workflows and a zero buffer size.

Paused generation accepts retained completions and runs with an attached
callback. Pending starts, unattached running workflows, cancellation and
termination still block generation. The result writer supports successful
batches on paused schedules only. It is not wired to an outbound start
RPC. Migration with pending starts still needs callback reconciliation,
retry and deferred-start handling.

Actions at 99440305 passed CHASM interop 51733896063, scheduler_invoker
51734602460 (eight combinations, 24 persisted invoker comparisons),
Worker components 51733896040 and CI 51733896079 (176 comparisons).

## Scheduler completion callbacks

CompleteNexusOperationChasm now accepts scheduler root references on the
existing History endpoint. Keep the scheduler's run ID when relaxing
reference consistency. Only workflow operations may fall back to another
run after reset. A callback belongs to a buffered start by request ID.
An unknown request (including an evicted start) succeeds without changing
the invoker. A duplicate logs the ignored callback and preserves the
original close time, status, action count and last result.

The original start's overlap policy decides whether to track completion.
For ALLOW_ALL a callback before the start response is ignored. A tracked
completion can arrive first. Persist it, then allow the start response to
fill in the run ID and start time exactly once. The CHASM overlay compares
both cases with Go before and after the response, with a Rust tree reload
between each step. A retained start-only run moves to recent actions
without changing the last result. Tracked completions retain the ten
newest by close time and rearm the generator. Failures preserve the last
successful payload. A success clears the failure, and a zero-size success
also clears the prior payload.

The scheduler_completion scenario seeds already-attached starts on Go
and constructs a root reference from the persisted run and archetype.
It calls the internal History RPC, reads Invoker and LastCompletionResult
from PostgreSQL after each delivery, restarts History and returns to Go
for a final DescribeSchedule. It covers success, failure, cancellation,
timeout, termination, empty success, conflicting duplicates and unknown
request IDs. It does not dispatch outbound starts or attach callbacks to
existing workflows. Migration with running workflows, backfills, pending/deferred work and
active scheduling remain guarded. The live scenario uses paused schedules
and does not establish visibility or pause-on-failure parity.

Actions at 700a0dc1 passed scheduler_completion 51739976362 (8/8,
including four Rust restarts and eight Go rereads), CHASM interop
51739946897 (early callback and duplicate replay), nexus_chasm
51741392419 (8/8) and CI 51739902751 (176/176).

## CHASM scheduler visibility writes

The root provides search attributes and a ScheduleListInfo memo. CHASM
compares the loaded values with the closing transaction, and the existing
Visibility child invalidates earlier queue tasks by transition count.
Do not attach a Visibility child to a sentinel. The History visibility
executor acquires the exact scheduler run and validates the task before
reading the latest tree. It releases the lease before the store write.

ExecutionStatus uses TemporalLowCardinalityKeyword01. The predefined
TemporalSchedulePaused flag stays under its own name. The next action
and idle deadline use TemporalDatetime01 and TemporalDatetime02. Write
TemporalInt01 and TemporalInt02 even for zero running or buffered starts.
A run with a completion is retained history. Only tracked, incomplete
runs count as running. Starts without run IDs count as buffered.

The combined visibility memo keeps user Memo under __user__ and
ScheduleListInfo under __chasm__, both as JSON protobuf payloads.
Merge stored start-only actions and recorded invoker runs, sort by actual
start time, then retain the last five. Include the generator's full future
list. Omit timezone data and cap interval, structured calendar and excluded
structured calendar fields at ten each.

The scheduler_visibility comparison uses a paused Go-created schedule
with six callback-tracked runs. It filters ListSchedules on schedule ID,
paused state, next action time, running count and zero buffered starts.
Both Go and Rust Frontends must read the five expected workflows with
their timestamps and statuses, ten future times and the original user
memo. It observes counts of six, three and zero across two callback
batches, a History restart and Go takeover. This covers upserts on an
existing schedule. Fresh migration, outbound starts, backfill execution
and closed-schedule deletion remain outside the comparison.

At 7584b0d1, Actions scheduler_visibility 51746642761 passed 8/8 with
48 listing checks. CHASM interop 51746646607, nexus_visibility
51746713344 (8/8) and CI 51746603773 (176/176) also passed.

## Fresh migration of paused schedules

History can create a scheduler through CreateFromMigrationState if it
is paused, has a spec, action, generator, info and invoker, and has no
pending work. Retained completed entries with a recorded run ID and a
positive attempt are history. Unfinished runs, buffered or deferred starts,
cancel/terminate requests, backfills and reverse migration still require
the Go owner. Reject them before committing any execution. An existing
sentinel still yields Unavailable and an existing real schedule yields
AlreadyExists. A retry cannot replace the first migration's data.

Use the stable namespace ID to validate ownership and replace the V1
namespace name with the current name. Preserve the conflict token and
completion result. Create an empty LastCompletionResult when absent
because Go dereferences that field. Initialize the scheduler and child
event logs, invoker, generator and visibility child in one transaction.
The immediate generator advances the paused cursor and arms its next
wake. No invoker RPC or callback attachment is required in this subset.

The scheduler_migration comparison submits V1 conversion output directly
to the selected History owner. It retries with different notes and a
different token, restarts that owner, then switches to Go and reads
DescribeSchedule. Each phase waits for a five-second generator tick,
checks the timer and ten projected actions, verifies the indexed paused
schedule with zero running and buffered starts, and checks the original
run, memo, invoker and conflict token. A unique workflow ID prefix lets
the PostgreSQL check catch timestamp-suffixed target workflows too.
The live fixture uses an empty invoker. It does not exercise a V1 worker
signal, active scheduling, retained-action imports or outbound execution.

Actions at babbdaa7 passed scheduler_migration 51752993236 (8/8,
including four Rust creations and 24 checks for unintended starts),
scheduler_sentinel 51753001321 (8/8) and CI 51752906857 (176/176).

### Paused migration through the scheduler Worker

At 4102e341, Worker compatibility 51759127023 passed all four Go/Rust
scheduler Worker and History pairings. Run worker-compat.yml with
migration_only=true for this comparison. TestPausedMigrationWorker in
evals/worker/testdata/paused_migration_test.go seeds a paused V1 schedule
with Go, then gives its isolated queue to the selected SDK Worker.

The eval proxy forwards CreateFromMigrationState to real History and
returns Unavailable after the first successful commit. Wait for the
failed MigrateScheduleToChasm local activity marker before signaling
the same V1 run again. This is an explicit second signal. The local
activity allows one attempt. Both Workers accepted AlreadyExists on
the second call and closed V1 successfully. The test checks the Worker
identity on both markers and the exact sequence of History responses.

VerifyWorkerMigration checks the same CHASM run, paused listing, memo,
timer advancement and absence of target executions before restart,
after restarting the selected History implementation and after Go
takeover. Go DescribeSchedule also checks the original notes and zero
actions. The fault injection address applies only to the example Worker.
Shared polling remains guarded. Active schedules and pending work
remain outside the supported migration path.

Full Worker run 51760508088 exposed a connection refusal on the first
signal after swapping to Rust History. Membership had converged before
Frontend could reach History. At 03f303b7 the SDK reads the exact V1
run through Frontend with a 20-second deadline before signaling. This
keeps the readiness check free of writes and preserves the two expected
migration calls. Full Worker 51761372740 passed all four pairings,
Worker components 51761373652 passed and CI 51761373630 passed 176/176.

### One active fixed-interval start in isolation

The temporal-chasm active_schedule example handles one automatic SKIP
action from a single whole-second interval with zero phase. It takes
a scheduler snapshot and exact-run component reference in a private
directory. It advances the generator watermark and saves a BufferedStart
before exposing StartWorkflowExecutionRequest to the harness. File sync,
rename and directory sync keep that boundary across process restarts.
There is one writer per directory. This is an eval substitute for a
CHASM transaction, with no concurrent writer or shard ownership logic.

Use Go's GenerateRequestID inputs, including the quoted namespace ID,
quoted schedule ID, conflict token and both Unix millisecond times.
The workflow ID uses UTC RFC3339 truncated to seconds. The internal
callback envelope carries the same request ID and original component
reference. Reuse the durable entry after an ambiguous reply, even when
another interval has elapsed. Reject an unsolicited result or conflicting
run. A second acknowledgment for the same run leaves action_count at one.

CHASM interop runs TestRustActiveSchedule with Go's actual invoker
handler and a mocked Frontend. It compares the complete request,
decodes the callback and hands the recorded result back to Go for
duplicate task validation. The scheduler_active Evals scenario uses
a live Frontend and real History owners. The source schedule remains
paused in the cluster. Only the isolated copy is active. The Go harness
discards two start replies, restarting History and then handing it to Go,
checks callback registration on every delivery and counts target rows
directly in PostgreSQL.

This does not enable production active migration or dispatch. It does
not test a second action after completion, callback delivery to an
active schedule, arbitrary calendar specs, jitter, multiple overdue
actions, versioning, cancellation, backfill or concurrent owners.

After SwapHistory, read the target through Frontend before writing.
The first read must be NotFound and later reads must return the original
run. Run 51768113423 hit a connection refusal before the first Rust
start. With the read probe, 51770763564 exposed a separate registration
gap. Rust History tried to validate temporal://internal as HTTP.
The scheduler_active build now opts into temporal-history's
eval-scheduler-start feature. Only a single internal envelope pointing
to a scheduler root in the same namespace with a nonempty run and
matching request ID bypasses HTTP destination validation at registration.
The dispatch path remains guarded. Do not use this build for general
workloads, since closing a target requires internal delivery support.

CHASM interop 51770347462 passed the Go request and result comparison.
At 4eaa8a53 History CHASM handoff 51773061382 and scheduler_active
51773060686 passed. The latter used iterations=1 across eight service
combinations, four with Rust History. Each combination sent the same
request three times and observed one target execution and one callback.
Worker components 51773061444 passed. After Actions formatting at
67534393, default-build CI 51773149560 passed 176/176 comparisons
with the eval-only registration feature disabled.

### Direct Rust scheduler dispatch with paired Go control

The scheduler_active trial now creates two distinct schedule IDs per
service combination. Both use a paused cluster schedule and a private
active snapshot. The Go control transports the emitted request via
WorkflowService. With eval-scheduler-dispatch enabled, the Rust example
opens an official temporalio_client connection and calls WorkflowService
directly, using the persisted request ID, callback and workflow ID.
Its stdout reports the request after dispatch. Go never relays it in
the Rust arm. Dispatch requires the local eval Frontend, an evals-
namespace and the sentinel-test queue. No shared poller is started.

In --lose-reply mode Rust waits for a successful start with a nonempty
run ID and exits without recording the response. The test discovers
the current run separately through DescribeWorkflowExecution. It checks
the private protobuf after each of the first two process exits for
one pending start, no run ID or start time, no acknowledgment and zero
actions. The target already has one standby callback, including the exact
token header. After the same-owner History restart and Go takeover,
--dispatch records the third response directly in Rust. Two additional
processes must emit nothing. Count all target rows by prefix to detect
both duplicate runs and accidentally regenerated workflow IDs.

Use evals.yml with scenario=scheduler_active and iterations=1 for the
paired matrix. The Rust SDK feature is opt-in on the example crate.
The separate eval-scheduler-start History gate still covers registration
only. This fixture tests recovery from an ambiguous success across
process restarts. It does not inject a network outage inside the SDK retry loop.

At ee9a5660, scheduler_active 51779702346 passed all 16 trials. Each
of the four transport and History pairings appeared four times. CHASM
interop 51779705753, Matching 51781077733, Persistence 51781073817 and
default CI 51779653242 (176/176) passed. Worker 51779746344 passed
on retry after deployment-parent timed out at takeover_test.go:852
on the first run. No deadline change was needed. The initial manifest
push preceded Actions lockfile generation. Use the post-lock results
above for this branch.

### Internal scheduler completion after real workflow closure

The scheduler_delivery scenario uses the opt-in History feature
eval-scheduler-delivery. It includes eval-scheduler-start. A normal
build keeps both paths guarded. The only supported outbound case here
is a successful workflow with one automatic schedule callback. The
callback destination is temporal://internal. Require the request ID
from the envelope to match the callback state, the same namespace, a
scheduler root with an exact run, and the matching callback map key.
Revalidate persisted callbacks when loading a Go-owned workflow.
The namespace and run must survive handoff. Never relax a scheduler
reference to the current run.

Workflow completion persists the outbound invocation with the normal
callback task. Read the first result payload and close timestamp from
the workflow completion event under its lease. Release that lease,
route CompleteNexusOperationChasm through the existing History client,
then revalidate the invocation before recording the outcome. This
avoids holding the source workflow lock while acquiring the scheduler.
Internal callback tokens stay out of HTTP.

For this comparison Go owns generation of a single automatic interval
start and records its real target run in the scheduler. Limit actions
to one and pause before starting the target worker. The selected
History then owns both workflow closure and scheduler completion.
Check the source callback and receiver independently before injecting
a late result. A successful callback alone cannot prove reconciliation,
because unknown request IDs are intentionally acknowledged. Check
the receiver's exact result, run, request ID and close time across a
restart and Go takeover. This fixture does not enable ongoing active
scheduling, failed workflow closure or legacy tokens without envelopes.

At ff4d338d scheduler_delivery 51787484574 passed all eight combinations
with iterations=1. The logs show four Rust closures, four Go closures,
eight same-owner restarts and eight Go takeovers. Each of the 24 phases
verified a single successful callback attempt and replayed a conflicting
duplicate while preserving the completed start and payload. History
CHASM handoff 51787113917 and Worker components 51787113767 passed.
After formatting and a test-only borrow fix, default CI 51790416117 at
84d1bce1 passed 176/176 comparisons and the negative envelope tests.

### One action from Rust initiation through persisted closure

`worker/m1-scheduler-chain` combines `98414b29` (including `e9ea8668`)
with `5af354db`. Select `scheduler_chain` in Evals. Go History cells
run the native one-action Go control. Rust History cells create a paused
root in Rust, keep it paused and let only the isolated Rust SDK example
advance a copy by one hourly SKIP interval. Two accepted replies are
lost. After each History restart the example reads its synced protobuf,
reuses the request and exact callback reference, then acknowledges the
third response. The harness reads the workflow independently. No Go
WorkflowService call initiates the Rust trial.

Only the eval-scheduler-chain build recognizes x-evals-scheduler-run on
CreateFromMigrationState. This is a fixture bridge for importing the
acknowledged BufferedStart under the exact scheduler lease. It reuses
record_successes and never replaces the live schedule with the snapshot.
Go relays the result twice across a restart, then starts the isolated Go
SDK workflow worker. The real completion must reach the stored invoker
before any duplicate is injected. Check the source callback, result,
execution count and immutable completed start after restart and Go takeover.

This does not exercise production outbound polling, automatic recovery of
an unacknowledged start from the History database, concurrent dispatchers,
closure before acknowledgement, failed workflows or backfills. The
snapshot stores the pending request on disk. Normal builds retain the
paused migration and callback guards and ignore the fixture metadata.

Actions 51798212649 passed all eight scheduler_chain combinations at
2418e9b2, with four native Go controls and four Rust SDK starts. All 24
closure, restart and takeover checks retained the original result. Default
CI 51797342479 passed both jobs with 352 scenario pass lines at 43fbafbf.
The subsequent change at 2418e9b2 only shortens the root borrow in the
feature-gated import so the opt-in build can look up the invoker mutably.

### Persisted one-shot scheduler outbound polling

`worker/m1-scheduler-poll` supersedes the acknowledgment bridge for
`scheduler_chain`. Build temporal-server with `eval-scheduler-chain` only
in this trial. The earlier `scheduler_active` example remains an independent
control. The chain no longer builds that example, reads a snapshot, imports a
result or interprets `x-evals-scheduler-run`.

The Rust migration handler accepts an isolated evals namespace, a chain ID,
a single hourly SKIP action on sentinel-test and one remaining action.
The generator consumes the action and pauses in the transaction that writes
the buffered request and scheduler.execute task. Rust routes this side effect
through the existing outbound queue using the loopback Frontend destination.
Go normally adds scheduler.execute without a destination on the transfer
queue. The two trials hand the pending outbound task either to a fresh Rust
process or to Go. This does not cover the opposite direction of recovering
a pending Go transfer task in Rust.

On dispatch History validates the CHASM task against its persisted transition
and offset. It releases the lease before the official SDK call and reloads
and revalidates the request before recording success. The first two Rust
History processes discard successful replies. Each has a distinct process
log. The harness matches the request, target and independently observed run
in each log, checks the unacknowledged row and counts executions before
restarting. The third process must record the same run without resubmission
by the harness. The Go SDK workflow worker starts only after that check.

No production activation, concurrent invocations, early workflow closure,
backfills, general calendar support or terminal error handling are enabled.

In 51811246532 Go recovered the original run and marked HasCallback, but
retained a backoff timestamp and advanced Attempt to 2. The initial test
incorrectly required Attempt 1 even after Go took ownership. Check exact
pending data on the Rust restarts. After Go recovery allow positive retry
counts while still requiring the original request, workflow and run IDs,
a start timestamp, callback attachment and exactly one execution.

Actions 51808083483 passed the Rust recovery trial on e60f0c9f. Expanded
run 51813742520 on 55f7b040 passed all eight service combinations. Four
native Go controls and eight Rust-initiated schedules yielded 36 successful
closure, restart and takeover checks. Four pending requests recovered under
Rust and four under Go. Go recorded Attempt 2 twice and Attempt 1 twice.
Each retained exactly one target execution and the original payload after
conflicting duplicates. Default CI 51808161609 on 16e62f03 passed both jobs
with 352 scenario pass lines. Later changes affect the focused Go harness
and documentation only.

### Reverse scheduler handoff from a pending Go transfer

`worker/m1-scheduler-reverse` adds `scheduler_reverse` to Actions. The Go
server is built with an eval-only overlay of invoker_tasks.go. It returns
Unavailable after a real successful start and before UpdateComponent can
record the result. The overlay is only active for an explicitly faulted
History process. No scheduler state, task or workflow is inserted by SQL.
The harness pauses the one-action schedule and decodes transfer_tasks and
the persisted Invoker metadata, matching the scheduler run, execute type,
component creation transition, task transition and offset. A physical row
alone may simply be waiting for queue checkpoint cleanup.

The opt-in Rust transfer handler accepts a destination-free scheduler.execute
on the Invoker of an isolated chain-reverse schedule. It checks a single
five-second SKIP action, the remaining action count, the paused root and
Go's backoff eligibility against Invoker.LastProcessedTime. It reuses the
SDK dispatch and lease revalidation from the outbound trial. Go controls
repeat the same fault on a fresh Go process. Rust candidates lose another
reply under Rust, restart, and must record the same run before the isolated
workflow worker starts. Compare one target execution, successful callback,
original payload, restart and final Go describe after conflicting duplicates.

This covers a start already accepted by Frontend. It does not establish
pre-dispatch failover, concurrent execution, generic schedule policies,
workflow failure or early callback reconciliation. Production remains off.

Reverse run 51817566622 at 356a6742 passed all eight combinations. Logs
showed 16 matching physical and logical pending transfers, 16 dropped
reply checks, four Rust recoveries, four Go controls and 24 successful
closure, restart and final Go handoff checks. Two Go controls finished at
Attempt 2. All Rust recoveries in this run finished at Attempt 1.

On the Actions-formatted head e710e9b1 the original forward scheduler_chain
regression 51819888337 passed eight combinations and 36 completion phases.
Default CI 51817652942 passed both jobs with 352 scenario pass lines.

### Scheduler ownership change before Frontend acceptance

`worker/m1-scheduler-predispatch` combines 62b27ac7 and 0e37fecd. At bc97a0b7,
Actions `scheduler_predispatch` 51829062051 passed all eight combinations.
Four pinned Go to Go controls, four Go to Rust transfers and four Rust to Go
outbound handoffs each reached a process-specific barrier before calling
Frontend. The Actions overlay stops Go after reading an eligible start. The
opt-in Rust handler stops after releasing the scheduler lease. Each trial
required DescribeWorkflowExecution NotFound, zero target rows, and a physical
queue task matching the live Invoker side effect, including the run, component
transition, task transition, offset and destination.

The second owner made the first accepted start and lost its response. After
restart it recorded the same run and request. All 12 trials confirmed one
execution and all 36 completion, restart and Go reread phases retained the
original result after a conflicting callback. The post-acceptance regressions
also passed 8/8 each, with 36 phases in scheduler_chain 51829505731 and 24 in
scheduler_reverse 51829058804.

Earlier Go controls in 51826362586 and 51826294598 advanced Attempt to 2 and
persisted BackoffTime during the ownership change. The comparison permits only
an increased Go attempt with an advancing retry deadline, checking every other
pending field by protobuf equality. The current process must still log the
successful reply before dropping it. No production start path was enabled.
Coverage remains limited to one automatic SKIP action in the isolated evals
namespace, with real process replacement and no simultaneous History owners.

Default CI 51829510053 passed both jobs on bc97a0b7 with 352 scenario pass lines.

### Completion before scheduler start acknowledgment

At 89afb0dc, Actions scheduler_early 51841968665 passed 8/8 combinations.
The pinned Go overlay and opt-in Rust History handler hold the original successful
Frontend reply outside the lease. Only then does the worker complete the target.
The harness reads the success payload and completed status with a close time,
HasCallback set, and no RunId or StartTime in the Invoker. It checks the queued
physical and logical task before releasing the reply. A tracked completion does
not invalidate the pending acknowledgment. Rust now permits the matching pair
of Completed and HasCallback on a pending one-shot SKIP action. The stored
result and close time survive the late acknowledgment and conflicting redelivery.

All 16 trials observed one target execution and the same run ID. Each pairing
of Go and Rust owners ran four times. Ownership changed after acknowledgment,
with 48 restart, duplicate callback and final Go read phases. Regressions passed
in scheduler_chain 51842016830, scheduler_reverse 51842020665 and
scheduler_predispatch 51842024252. Production starts remain disabled.

Keep dropped responses separate. Earlier Go baseline 51838755731 dropped the
original response, persisted the real completion and still had no recorded run
at the 35 second deadline, with Attempt 2 and BackoffTime. That run did not
capture the RPC status. See the separate scheduler_closed diagnostic for
observations with instrumented retries.

### Scheduler ownership while a start response is in flight

At 4a03215f, scheduler_ownership 51847856682 passed all eight combinations.
Each trial held a successful reply outside the scheduler lease, closed the shard
through History, and observed a persisted range change from 2 to 3 with exactly
one target execution and the original pending BufferedStart unchanged. The Rust
trial also required a held reply for the same request in the replacement range.
Releasing the barrier allowed the current owner to record the run. All 24
completion, restart and final Go read phases retained the original result.

The opt-in Rust handler now asserts storage ownership before dispatch and after
the RPC, before reacquiring the workflow lease. The exact logical task and
request are revalidated and the range-conditional write remains the final guard.
This does not make an external RPC atomic with a shard change. Retries still
need the original request ID. The rotation runs inside one History process and
checks persisted effects. It does not require the old handler to survive shard
shutdown, or establish behavior under simultaneous independent cluster owners.

Default CI 51847832941 passed both jobs on 4a03215f with 352 scenario pass
lines. Each regression passed eight combinations on the same code. Early
completion 51851340556 covered 48 phases, pre-dispatch 51851343583 and chain
51851346692 covered 36 each, and reverse 51851349837 covered 24. The separate
closed-response diagnostics and their RPC instrumentation are excluded.

### Concurrent scheduler ownership across History processes

`worker/m1-scheduler-concurrent` combines d86c4fa1 and 6df7d39d. On 3a7a1aa6,
Actions `scheduler_concurrent` 51864955531 passed all eight service combinations.
Two History processes use distinct loopback addresses in the same membership
ring. The original process stops after Frontend accepts the start. Its replacement
must hold a successful response for the same request, workflow and run under a
new shard range before the original resumes.

All four Go→Go and four Go→Rust trials rejected range 2 against 3. All four
Rust→Go trials rejected range 7 against 8. Before and after resumption, SQL
showed one target execution and the same pending action. Only the replacement
acknowledged the run. All 36 completion, restart and final Go read checks kept
the original run and callback payload, including after conflicting late delivery.

The Go overlay parks the acknowledgment before opening its SQL transaction.
It gives that resumed write a fresh five-second I/O deadline while preserving
the captured range and normal SQL lock check. Pausing earlier produced ownership
routing, cancellation or deadline errors (51858687592, 51860392437, 51861926078),
which cannot prove SQL fencing. Rust rejects the stale owner at the post-RPC
storage ownership check before mutation. This exercises delayed acknowledgment
under controlled process suspension. It does not simulate a dropped transport
response or enable scheduler starts in production.

Full CI 51864905895 passed on 3a7a1aa6, including the production service
matrix, official SDK comparisons and isolated Worker controls.

### Four-way scheduler replacement

`worker/m1-scheduler-four` combined 39508147 with 04cbaf5f. All 16 Actions
runs passed on bf97edaa001f71324f10a24cd4427bd5a2c8ab0a, including full CI
51873509843. Concurrent ownership 51873509190 now gives each Rust-origin
trial its own schedule for Rust and Go replacement. Four trials per direction
observed Go→Go and Go→Rust ranges 2→3, Rust→Rust 7→8 and Rust→Go 12→13.
Ranges reflect trial order. The required invariant is a newer range that
remains stable while the old owner resumes. All 16 stale owners reported
range mismatch, with one target and a pending action on both sides of resume.
The replacements acknowledged the original runs. All 48 delivery, restart and
Go reread phases preserved the callback payload and single completion.

On that same revision, ownership 51873529963 and reverse 51873540651 passed
24 phases each, early completion 51873532649 passed 48, and pre-dispatch
51873535309 and chain 51873538048 passed 36 each. The test retains the Go
write deadline control described above. Production guards and the separate
dropped-response experiment are unchanged.

### BUFFER_ONE on paused manual trigger batches

`worker/m1-buffer-one` preserves the four-way evidence in a0250f25. Actions
verified 408a5c6a11c0f5735dcee81a94508cf07b02f00b with CI 51898371221,
`scheduler_buffer_one` 51898396624 and `scheduler_concurrent` 51903486996.

Pinned Go's `ProcessBuffer` selects the first non-overlapping start even
before its run ID is recorded. The first subsequent BUFFER_ONE start survives
as attempt -1. Further starts increment `OverlapSkipped`. On completion Go
resets the deferred attempt to zero and sets its desired time to the prior
close time. The Rust CHASM processBuffer task follows this ordering and puts
scheduler.execute on the transfer queue for takeover by either implementation.
Manual starts use AllowDuplicate and pass through the preceding result.

The comparison migrates three pending manual triggers with distinct IDs and
nominal times while the target worker is stopped. It suspends the initial
owner with the first reply held, checks both retained entries across stale
rejection, then restarts the replacement before polling. Four trials each of
Go→Go, Go→Rust, Rust→Go and Rust→Rust observed one target before release,
two total actions in order and one skip on final Go describe. All 48 phases
checked the original inputs, the second history's last completion payload,
the distinct final result, desired time and SQL execution count. The SKIP
regression separately passed 16 stale rejections and 48 delivery phases.

This remains behind `eval-scheduler-chain` with `chain-buffer-` schedules,
`sched-buffer-` request IDs and an isolated target queue. The fixture supplies
pending entries directly via CreateFromMigrationState. Live PatchSchedule,
backfiller generation, automatic overlap, retry/backoff, mixed policies and
arbitrary manual request IDs remain uncovered. The controlled Go SQL deadline
and delayed acknowledgment are unchanged. Dropped-response instrumentation
remains on its own branch.

### Mixed SKIP and BUFFER_ONE manual batches

`worker/m1-scheduler-mixed` extends a1a6236f. Pinned Go selects the first
non-overlapping trigger when idle, even when its policy is SKIP. Once busy,
the incoming trigger's own policy determines whether to defer it. SKIP cannot
claim the waiting slot. A later BUFFER_ONE cannot replace an earlier one.
Rust now applies that rule to explicitly tagged manual entries in the guarded
BUFFER_ONE migration fixture.

Actions 51908263739 on 21fba972c2f3b24ae1c2373bb674a3446c589bf2 exercised
two batches (S = SKIP, B = BUFFER_ONE, positions counted from one):

| Input | Started in order | OverlapSkipped |
| --- | --- | --- |
| S S B S B | 1, 3 | 3 |
| B S S B B S | 1, 4 | 4 |

Each batch passed four trials per Go→Go, Go→Rust, Rust→Go and Rust→Rust
handoff. The 32 stale rejections left the same pending and deferred requests.
SQL root reads showed the same skip count before and after stale resumption,
with zero actions acknowledged, one after restart and two after completion.
All 96 completion, restart and final Go checks preserved both completed entries,
run order, payloads and two physical executions. Final Go Describe confirmed
no remaining buffer or running workflows. CI 51908241326, BUFFER_ONE regression
51908269701 and SKIP regression 51908272480 passed on the same revision.

This covers explicit per-trigger overrides in migrated batches on a paused
schedule with BUFFER_ONE default. Live patching, unspecified policies, active
automatic overlap and retry backoff remain outside this comparison.

### Live manual PatchSchedule handoff

`worker/m1-scheduler-patch` starts with an empty paused migration. The eval
calls the CHASM SchedulerService.PatchSchedule RPC on History for each trigger.
Pinned Go runs an immediate backfiller. Rust materializes its single entry in
the patch transaction and uses the existing processBuffer and execute tasks.
Both use the trigger timestamp, a random backfiller UUID and the time-derived
UUID computed from the namespace ID, schedule ID, incremented conflict token
and nominal/actual milliseconds. Go target IDs use whole UTC seconds, so the
eval separates the two retained triggers by at least one second.

CHASM update request IDs live in the tree request IDs node, independently of
workflow start IDs. Rust uses the pinned defaults of 50 IDs and seven days.
Replaying a successful patch returns success without changing the conflict
token or appending work. The controlled stale write test still holds the
initial dispatcher and lets a new History process own the shard.

Actions 51917082046 on 8a353ff0b52f3f37a9e45b5bc53855dc6ac37fd6 passed
four trials per Go→Go, Go→Rust, Rust→Go and Rust→Rust handoff. The initial
SKIP, SKIP, BUFFER_ONE, SKIP, BUFFER_ONE calls selected positions 1 and 3.
All initial IDs were retried immediately and on the replacement. After the
first acknowledgment, another SKIP and BUFFER_ONE could not displace the
waiting action. Seven distinct patches produced two ordered executions and
five skips. All 16 stale owners were fenced. The 48 completion, restart and
Go reread phases checked SQL counts, conflict token, result propagation,
retained run IDs and replay safety. Final Go Describe confirmed the order
and empty buffer. CI 51917084999 and regressions for mixed policies
51920802438, BUFFER_ONE 51920805719 and SKIP 51920808617 passed on that SHA.

The Rust handler is gated by eval-scheduler-chain for isolated paused schedules
with BUFFER_ONE default, explicit SKIP or BUFFER_ONE immediate triggers and
nonempty request IDs. This does not cover public Frontend routing, concurrent
same-second target collisions, general backfiller persistence, range or combined
patches, dynamic retention settings, or automatic active-schedule overlap.

### Public scheduler patches with a fixed History owner

Use Evals `scheduler_public_trace`, `history_trace=true`, `iterations=1`,
`history=rust` and all other services `go`. The earlier `scheduler_public`
trial swaps owners and holds replies. This trace leaves the processes running
and waits for the first real start acknowledgment before adding more work.
The Go harness seeds a paused one-hour schedule directly on 7234 through
CreateFromMigrationState. That setup call is excluded from peer coverage.
Only the pinned Go server's SchedulerService client is instrumented. This
service shares the History listener but has a separate RPC inventory.

Five manual patches are each sent twice through the public Go Frontend,
then replayed before two extra patches. All seven are replayed after
completion. The trace requires 24 OK PatchSchedule calls to 127.0.0.1:7234
on each side and unchanged process and listener identities. PostgreSQL
checks cover the conflict token, selected requests, deferred start, five
skips, two target executions, callback order and last result. The Go SDK
reads both workflow histories to check input and result propagation.

The Rust path requires `eval-scheduler-chain` and the isolated `chain-buffer-`
fixture. This trial does not enable production scheduling, cover public
creation or general DescribeSchedule, or demonstrate a restart. Keep the
separate ownership and same-second collision controls for those failure modes.

Actions 52035495688 passed on 6651e32221f5c29b11dddd24081d58b3922152f6.
Both fixed-owner windows recorded 24 successful scheduler patches. Each
retained triggers one and three, skipped five, and kept the same two ordered
run IDs and payloads on the post-completion replay. No peer swaps occurred.

### Public creation and describe across a History restart

Evals `scheduler_create`, `history_trace=true`, `iterations=1`, `history=rust`
and all remaining services `go` use pinned Go Frontend, Matching and Worker.
The control also uses Go History. Creation rollout is explicitly 100 percent,
CHASM routing is enabled and the legacy workflow sentinel is disabled to
isolate the scheduler service. The public client uses WorkflowService, with
no direct scheduler seed. Go Frontend validates and canonicalizes the spec
and routes to SchedulerService on History. This does not test Rust Frontend,
the V1 sentinel collision protocol or the legacy workflow fallback.

Each process window issues Create twice with the same ID, then uses a new
request ID for the occupied schedule, then reads Describe. Both windows
require OK, OK, AlreadyExists with the exact schedule ID, then OK. Only
History changes PID between windows. PostgreSQL must retain one root with
the same run ID and conflict token and no target executions. Describe checks
paused state, default SKIP and 365-day catchup, ten hourly times and a
positive state size. Restart equality excludes the physical size estimate.

The Rust code is gated by `eval-scheduler-chain` and `eval-paused-` IDs.
It reuses the paused tree initializer with a fresh event log and a persisted
create request ID. It excludes initial patches, custom memo/search fields,
limited actions and active schedules. Describe defaults are applied to a
copy. This scope does not enable general production schedule creation.

Run 52038859125 showed that generic gRPC status conversion reports Unknown
for a typed Go conflict. Use `serviceerror.ToStatus` at the caller. In
52040291982 Rust passed the initial window, but the pinned Go Frontend still
had a refused connection cached immediately after Rust History restarted.
Only an initial replay refusal for 127.0.0.1:7234 with no connected peer may
be retried for eight seconds. Record those attempts separately and require
the complete sequence on the verified listener regardless.

Actions 52043952680 passed at cb3e4e8edb19bbe0b83c75a16a59ca6761e7490e,
including formatting. Go History changed PID 13561 → 13719 and Rust History
19428 → 19527. Each side recorded eight connected RPCs with matching
outcomes. The Rust restart also recorded four peerless refusals before the
first successful replay, versus none on Go. Recovery passed, but immediate
post-restart connectivity was not identical.

### First attempts after History replacement

Evals `scheduler_restart`, `history_trace=true`, one iteration, only History
set to Rust. Each side uses one Go Frontend for six same-address History
replacements. Three immediate checks alternate with three checks delayed
three seconds after health and membership converge. Each uses a single
public CreateSchedule replay on a fresh client with retries disabled.
The pinned Go Frontend has its own internal retry policy. The overlay logs
each of those attempts in order, including attempts with no connected peer.
A separate direct Describe and PostgreSQL read check the same original
schedule run and token. Neither read substitutes for a public success.

Control 52046288758 at 251243709 observed Go first-attempt success 3/3
immediate and 3/3 settled. Rust was 0/3 immediate and 3/3 settled. Its
immediate windows recorded four refusals, four refusals, then two refusals
followed by a connected OK. Thus the public results were Unavailable twice
and OK once. All fresh direct reads worked. The evidence distinguishes a
peer reconnect window from a scheduler rejection. Go's replacement reached
readiness in 5.33–5.59 seconds and Rust in 0.28–0.79 seconds. Pinned
`go/service/history/service.go` waits five seconds after shard acquisition
before publishing SERVING. The Rust readiness task now does the same for
both health names, concurrently with replication. Draining cancels the
task. This changes readiness timing for all Rust History starts.

### Default-build public limited ALLOW_ALL schedules

Evals `scheduler_once` uses the same pinned Go Frontend routing configuration
as `scheduler_create`, with legacy workflow sentinels disabled. The Rust
server is built without scheduler evaluation features. History creates a
new CHASM schedule with one remaining action, one zero-phase whole-second
interval from 5 through 86400 seconds and explicit ALLOW_ALL. No initial
patch, custom schedule memo/search fields or versioning override is accepted.
The evaluation uses a random schedule ID and private target queue. The
production path has no fixture URL, namespace or target-name dependency.

The first UTC boundary uses the initial conflict token to derive Go's
deterministic start ID. The timer transaction consumes the limit, increments
the conflict token, records the pending action and enqueues scheduler.execute
as a transfer. History releases the lease for the configured Frontend RPC,
then rechecks shard ownership and rebuilds the exact pending request before
recording the result. ALLOW_ALL records a start without a completion callback.
The target workflow result is checked separately. This does not implement
recurring schedules, active tracked overlap policies, V1 sentinel bridging,
idle deletion, or general dispatch failure reconciliation.

52046934731 passed the first active comparison at 30518c085. Run 52048214737
at ad9d1345b also verified formatting and the actual target start event,
including scheduler identity, private queue, payload and both scheduled search
attributes. Both sides replaced History before the first fire, retained a
single schedule run, started one workflow, returned the expected result,
replayed creation and crossed a second boundary with one target execution,
token 2, no remaining actions and no pending work.

Regression 52048273397 at ad9d1345b retained all 24 public patch successes
on each side with the evaluation feature enabled. Strict restart run
52049225377 at 02cc9dd731bb695eecf9a60183357bdf19e1915e required exactly
one connected OK per restart. Both sides passed all three immediate and
three delayed checks with zero internal retries or peerless errors. Rust
replacements reached serving health and membership in 5.32–5.58 seconds.

Default-build scheduler_once 52049325722 passed at that same 02cc9dd73
revision. Both public windows on both implementations traced one successful
CreateSchedule and DescribeSchedule each. Each side completed exactly one
disposable target and retained token 2 with zero actions remaining.

### Recurring limited ALLOW_ALL intervals

Actions [52055867497](https://github.com/auenkr/temporal-rs/actions/runs/52055867497)
passed scheduler_recurring at 0adc4f9c572498dd38f2f84601617161a187ad3e
against Go 6f1263af4e13f70502187053004d4680d582e043. Use history_trace=true,
history=rust, frontend=go, matching=go and worker=go with the default build.
Only History changed PID after the first persisted start. Rust reached
serving health and membership in 5.30 seconds. Both windows on each side
had one connected OK each for CreateSchedule and DescribeSchedule.

The timer consumes one action and increments the token. Until the transfer
is acknowledged, the persisted action count still identifies the same UTC
boundary and pre-consumption token for reconstructing the start request.
Acknowledgement advances the count and schedules generation again. Keep
the full count independent of the ten-entry recent action list.

The test replays creation before the second 15-second boundary. Both sides
kept the original schedule run and the first target run, returned all three
private-queue results, and matched start histories and scheduled attributes.
After the fourth boundary PostgreSQL still held exactly three targets and
the root and public description agreed on token 4 and zero remaining actions.
This covers finite limits and one outstanding start RPC at a time. It does
not establish unlimited recurrence, multi-boundary outage parity, lost RPC
reply recovery, or tracked overlap policies.

### Unlimited ALLOW_ALL and a two-interval outage

[Actions 52058774605](https://github.com/auenkr/temporal-rs/actions/runs/52058774605)
passed scheduler_unlimited on 538a5f40bb73e6f26a3442c901d4b4cbbd02ef58.
Use history_trace=true, history=rust and Go for all peers. The baseline
uses pinned Go 6f1263af4e13f70502187053004d4680d582e043. Go leaves token 1
unchanged for unlimited actions. The nominal boundary distinguishes start
requests. Compare catch-up results by schedule time because actual starts
may arrive in a different order.

After the first persisted target the harness stopped History for 31 seconds
across two 15-second boundaries. Including this delay, Go was ready in 36.35s
and Rust in 36.34s. Both retained the original schedule and first target on
create replay, recovered both missed starts before tick four, completed all
four targets and advertised ten correct future boundaries. Each trace had
one connected OK per expected RPC including DeleteSchedule. Two seconds
past tick five, PostgreSQL still showed a closed root and exactly four targets.

Rust serializes start acknowledgements without waiting for target completion.
Deletion supports settled fixed-interval schedules only. This run does not
test deletion during dispatch, large buffer overruns, missed actions outside
the default catch-up window, or lost start replies.

### Expired intervals and a lost committed start response

[Actions 52066260824](https://github.com/auenkr/temporal-rs/actions/runs/52066260824)
passed scheduler_catchup at e5e80f788a22493f0d33757beaedbf29de8ca46c with
history_trace=true, history=rust and all other services Go. The Actions-only
Frontend overlay returns Unavailable once after History commits a disposable
start. On both sides the retry matched the lost request, workflow and run IDs.
After 31s down, one 15s boundary was older than the 12s window and one was
eligible. Both roots and public descriptions reported one miss, token 1 and
three starts including the next live tick. After settled deletion the same
root stayed closed and SQL still counted exactly three targets past tick five.

Count expired ticks independently of successful actions. Skips advance the
nominal time without consuming the action budget. Whole-second windows only,
with Go's 10s minimum for positive values and 365-day default for zero/unset.
This fault tests a lost response while the scheduler is running. It does not
combine response loss and process death before acknowledgement.

Verify persisted catch-up before replaying creation in scheduler_catchup.
Earlier immediate replays failed before connecting on Rust (52060648129)
and Go (52062866629). Keep scheduler_unlimited and scheduler_restart as
separate immediate-readiness controls. This pass does not resolve that race.
### M2 immediate replay and the Go Frontend channel

At 32e22be08, run 52063446976 artifact 17958472669 shows Rust History
rejoined at 05:59:46.351 UTC on December 27, 2026. Health and membership
passed at 05:59:51.415. Go Frontend still logged refusals at 51.458 and
51.507. Three peerless CreateSchedule attempts preceded one connected OK.
Run 52060784186 had two. Both fail strict acceptance. The same symptom
occurred on the Go baseline in 52062866629. Short restart control 52060628766
passed all twelve first attempts. Health alone cannot establish that a
separate process's cached gRPC channel has reconnected.

Pinned Go caches internode connections by address. Its History pools delay
close by 60s, sweep every 30s and cancel pending eviction on rejoin. The
31s outage can therefore preserve the original channel through restart.
The Go dialer uses exponential backoff with a 10s cap before jitter. The
server's five-second stabilization period can end before the next dial.
Peerless RPC errors alone do not count actual network dials.

On 4ee668cd67e086aa134afb9e886001ee4823fa02 use history_trace=true,
history=rust and all other services Go. The passive overlay logs Unix ns
for TCP dial results, pool evictions, scheduler channel addresses and state.
Compare launch and health timestamps with Frontend logs on the same runner.

* [Default control](https://github.com/auenkr/temporal-rs/actions/runs/52068778786)
  retained each channel through seven failed dials. The first successful
  post-launch dial was +3.162s Go and +1.097s Rust. [Repeat](https://github.com/auenkr/temporal-rs/actions/runs/52071963661)
  saw +3.252s and +4.235s. Both passed strict scheduler_unlimited. Neither
  instrumented control reproduced a late dial, so the precise TCP timing
  of earlier failures remains inferred.
* [scheduler_reconnect](https://github.com/auenkr/temporal-rs/actions/runs/52068775866)
  changes only history.connectionCloseDelay to 0s in the disposable config.
  Go Frontend evicted the departed address on each side. New channels dialed
  at +289ms Go and +131ms Rust. Health and membership passed at +5.298s and
  +5.302s. Immediate CreateSchedule arrived on READY channels at +5.331s and
  +5.337s respectively. Each public call had exactly one connected OK.
  Both sides completed four targets and deletion held across tick five.

Keep scheduler_unlimited as the default control. No extra sleep, retry,
backoff reset or health change is used. Zero delay is for this single-host
fixture with ownership caching disabled and no in-flight calls to drain.
It relies on a pool sweep during absence and is not a production default.

### Default reconnect across five paired outages

Actions 52076082960 (evals artifact 17964757596), tested commit
`e8a9d972b9c9ff89ef3499579d5e3009fbe834bd`, finished red. The fixed
`scheduler_timing` sample alternated owner order with fresh processes and
Postgres databases, Go peers, default scheduler config and 31s down per
sample. No readiness change, caller retry or replacement sample. Times in
ms from History launch, rounded to nearest ms. Each sequence is one public
replay and shows all internal CreateSchedule attempts in order (U means
Unavailable, O means OK). Only O alone passes.

|Pair|Owner|Healthy and joined|Public replay|First invoke|TCP connected|Attempts|
|---|---|---:|---:|---:|---:|---|
|1|Go|5316|5354|5354|4328|O|
|1|Rust|5312|5350|5352|5598|UUUO|
|2|Rust|5311|5349|5350|7888|UUUU|
|2|Go|5312|5350|5351|6495|UUUU|
|3|Go|5312|5351|5352|4362|O|
|3|Rust|5309|5346|5348|5375|UO|
|4|Rust|5310|5346|5346|5347|UO|
|4|Go|5314|5353|5353|7015|UUUU|
|5|Go|5314|5355|5356|5966|UUUU|
|5|Rust|5314|5352|5353|5346|O|

All three READY first invocations passed. All seven TRANSIENT_FAILURE
first invocations preceded the successful TCP dial and failed. Rust pair 4
missed by just 0.351 ms. The existing Frontend attempts recovered three
Rust calls but each still failed strict acceptance. In Go pairs 2, 4, 5
and Rust pair 2 the public call failed and fallback DeleteSchedule did
not establish cleanup. Passive observation captured the later dial without
reissuing replay. These disposable samples cannot certify settled deletion
for those four cases. Both owners reproduce the cached channel race.
Five pairs cannot establish relative failure rates.

Use pair-N/{go,rust}-events.json for raw nanoseconds. Ignore the four
positive last-refusal entries in this run's timing.md. The initial filter
also matched public-result text echoing an earlier refusal. For example,
Go pair 2 last actually refused at -3086 ms, then reported the cached
error at +5637 ms. The follow-up restricts this field to dial events.
Connection, invoke and verdict fields use independent filters. No samples
were repeated to regenerate the report.

### Frozen trace audit and persistence limits

Actions 52082230484 passed at `ff420b13717ff56c42ea1fe3a34a6c886c69ac15`.
`scheduler_timing_audit` only downloaded the original evals artifact from
52076082960 and analyzed its logs. No cluster or replacement samples ran.
All ten reconstructed event arrays matched the originals. An independent
literal TCP refusal check agreed with the corrected filter in every row.
Only four last-refusal offsets changed, in ms relative to History launch.

|Pair|Owner|Cached public error formerly counted|Actual last refused dial|
|---|---|---:|---:|
|2|Rust|5609.277|-3441.314|
|2|Go|5636.722|-3086.076|
|4|Go|5634.580|-3071.282|
|5|Go|5616.226|-5600.778|

All other fields match, including seven strict failures and four public
failures. The audit's success validates the measurement only.

For each public failure, the passed pre-outage scenario required a durable
scheduler root, one recorded action with a run ID and one matching target
via `recorded(ctx, 1)` in evals/internal/scenarios/scheduler_once.go.
Replacement History logged schedule-specific work (Go start errors and
Rust CHASM transfer errors). This supports resumption of work but does
not establish a committed target or a final action count. Each replay
trace has four peerless Unavailable creates followed by four peerless
Unavailable deletes. No connected delete or subsequent describe appears.
The verifier returned before the post-restart database and target history
checks. The artifact has no database snapshot, and target.json records
service identity and listener metadata. The late TCP connection provides
no state read. Post-failure catch-up, uniqueness, final scheduler state
and settled cleanup remain unknown for all four samples.

### Independent durable observations after public failure

Dispatch `scheduler_durable` with history_trace=true, Go Frontend,
Matching and Worker, Rust candidate History and iterations=1. This is a
separate fixed five-pair diagnostic. It preserves the 31s outage, default
channel, immediate single public replay, existing fallback delete, and
strict first-attempt verdict. No API polling or additional retry. After a
failed verdict, two read-only PostgreSQL statements bracket the existing
12s passive window. Each joins executions to the CHASM root in one snapshot.
See pair-N/{go,rust}-durable.json and the corresponding console logs.

Build 52082646444 failed before trials due to a misspelled harness field.
Actions 52083166296 at `e0617e92405f40e45d494377c1c639baa61f006f`
(evals artifact 17966927778) ran all ten samples. Seven passed immediately.
Three failed publicly and kept the run red. Each had four Unavailable
internal create attempts and a failed fallback delete. Times in ms from
launch, and counts at first and second snapshots.

|Pair|History|Public call|TCP connected|Actions|Missed ticks with matching run IDs|Extra runs per target ID|Closed|
|---|---|---:|---:|---|---|---|---|
|1|Go|5325.731|6907.254|1 → 4|0 → 2|0 → 0|false → false|
|1|Rust|5326.119|6403.024|1 → 4|0 → 2|0 → 0|false → false|
|5|Go|5324.996|6001.526|1 → 4|0 → 2|0 → 0|false → false|

Each snapshot had exactly the original root run. By the second snapshot
both missed ticks had one retained target each with a run ID matching the
scheduler record. The window also crossed the fourth tick. Catch-up was
visible despite public failure, and cleanup had not settled. Counts cover
retained executions grouped by deterministic workflow ID, not attempted
starts, worker completion or future ticks. Two snapshots cannot establish
exact catch-up time or ordering relative to tick four. These results do
not fill the missing snapshots for the four failures in 52076082960.

### One-shot cleanup and tick five

`scheduler_cleanup_observe` uses the same dispatch settings as
`scheduler_durable`. Actions 52087284096, artifact 17968491547, tested
`64907ad4eb8c4dd7c85dc5aaedc5f27285f536ec`. The run remains red. Four
first replays passed, Go pair 5 recovered inside the original Frontend
call after Unavailable (still strict FAIL), and five failed publicly.
The strict peer report rejected failed scenarios and the recovered first
attempt. No replacement trials. Default config, 31s outage, readiness
and immediate replay unchanged. No second public delete in this diagnostic.

Each pair-N/{go,rust}-cleanup.json links one public delete to Frontend
invocations, peer results and SQL observations. See *-durable.json for
raw retained runs. All ten submitted a delete to Frontend. No sample had
an absent public submission.

|History|Public replay and fallback delete failed|Connected delete OK|
|---|---|---|
|Go|1, 4|2, 3, 5|
|Rust|1, 2, 4|3, 5|

In each failed case all four internal delete attempts were peerless
Unavailable. The public delete returned before the first successful
post-launch TCP dial (even Rust pair 4 by about 48 ms). There is no
observed delivery to History. The original root stayed open at verdict,
+12s and +32s with 1, 4 and 5 recorded actions respectively. Tick five
had a matching retained run in every case. Thus no closure was visible
through the last snapshot, and activity continued beyond catch-up.

Each connected delete had a History peer and OK. After tick five the
original root was closed with only ticks 1–4 recorded and matched to
retained runs. All samples had zero extra retained executions per target
ID. This split tracks Frontend transport on both owners. There was no
connected fallback delete after a failed public replay, so these data
cannot test that specific path or ambiguous lost delete replies. Peer
traces do not replace a server ingress audit. Snapshots bound conclusions
to the observed period and do not establish worker completion, physical
row removal, or the state of any prior trial.

### Lost public delete reply after confirmed closure

Actions 52091349406, evals artifact 17968219959, tested
`6c99f6d07a7e34260887a37078d8f17058511a0f` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Dispatch Evals with
`scheduler_delete_loss`, history_trace=true, iterations=1, frontend=go,
history=rust, matching=go, worker=go. One independent pair with fresh
Postgres databases. No outage or backoff manipulation. Earlier failed
trials are unchanged. See delete-loss/comparison.json, go.log, rust.log
and history-peers/{go,rust}/calls.jsonl in the artifact.

After the first action of an unlimited 15s schedule, an eval-only loopback
gRPC proxy forwarded one public DeleteSchedule to Go Frontend. It received
OK, checked the original persisted closed root, action and target, then
closed the downstream socket before sending a response. The raw client
had configured retries disabled. The harness required one proxy call and
Unavailable, read closure again, submitted exactly one explicit replay of
the same request directly to Frontend and checked persistence again before
tick two and three seconds after its boundary. Each side traced exactly
two connected History deletes at 127.0.0.1:7234 and verified service PIDs.

|History|Initial History|Client after cut|Replay History|Replay public|After tick two|
|---|---|---|---|---|---|
|Go|OK|Unavailable|FailedPrecondition (schedule closed)|NotFound|closed, one action and target|
|Rust|OK|Unavailable|NotFound (scheduler not found)|NotFound|closed, one action and target|

Both retained the original schedule and action run IDs. No second target
was visible. The strict comparison failed on the History replay status.
Go Frontend exposed the same legacy scheduler workflow NotFound to both
clients. Rust engine/scheduler.rs handles a closed schedule as missing in
Operation::Delete. Keep missing and closed cases distinct when investigating
compatibility. No server behavior or config was changed. This covers a
lost reply downstream of Frontend, not a lost History-to-Frontend reply,
SDK retry policy, worker completion or long-term retention.

### Closed delete replay parity and absent-ID control

Rust-only integration commit `4d52650f180f5560f95ce83150142a215421f63c`
reads the persisted sentinel and closed flags in one decode. As in pinned
Go `Scheduler.Delete`, a closed root returns FailedPrecondition with the
exact message `schedule closed` before mutation. The missing execution
path remains NotFound. Do not infer closure from non-running status alone.
Go Frontend routes both statuses to its legacy fallback, which returns
public NotFound in this fixture without a legacy schedule.

Actions 52093324708 passed at `bd56d1f099d26de9ed4fac5d6630f59aec5e395b`
(artifact 17970496054, delete-loss/comparison.json). Same dispatch as
above, including Go peers and pinned Go 6f1263af4. Both sides now require
exactly three connected History deletes in order, OK on initial commit,
FailedPrecondition with `schedule closed` on explicit replay and NotFound
for a never-created ID. Both clients still saw Unavailable after the cut
and public NotFound on replay and on the absent control. The missing ID
had no root or targets before or after deletion. The original root stayed
closed with one action and one target through tick two plus three seconds.
The earlier red run 52091349406 remains the regression evidence. This
focused comparison does not exercise a sentinel or concurrent migration.

### Sentinel collision and concurrent migration delete guards

Dispatch `scheduler_delete_guards` with one iteration, Go peers and Rust
History. This compares direct scheduler RPCs on pinned Go and Rust History
with separate databases. No production config changes or fallback retries.
The first paired run 52095647391 passed the sentinel collision on both
owners. Go deleted the paused migration winner and both replays returned
FailedPrecondition (`schedule closed`). Rust failed the initial delete with
`unsupported fixed interval schedule state`. The winner was paused with
SKIP, so `active::close` rejected it via `period`, which selects active
ALLOW_ALL schedules. Pinned Go Scheduler.Delete checks closed, sentinel
and pending workflow migration before setting Closed, without asking if
the schedule can dispatch.

Separate Rust change `dab6520206e3c7ab6fa0160011bd69029cc4da81` permits
closure for paused schedules with a spec, action and info showing no
running or buffered work. Existing invoker checks still reject any retained
buffered starts, cancellations or terminations. Active period checks,
sentinel, closed and pending migration guards are unchanged. The original
`4d52650f1` History handoff is unchanged.

Actions 52097460675 passed at dab652020 on both owners. A simultaneous
sentinel delete and import returned NotFound and Unavailable with the
expected messages. The sentinel run and decoded root stayed identical.
Two distinct imports released together for a fresh ID yielded one OK and
one AlreadyExists. The sole paused row retained the winning notes. After
one successful delete, both concurrent replay calls returned exact
FailedPrecondition (`schedule closed`). The closed run and root were
unchanged and neither case created targets. Actions 52099527331 passed
`scheduler_delete_loss` at the same SHA, preserving the active delete,
public NotFound, missing-ID control and no second tick.

The barrier synchronizes callers, not server lock ordering. This covers
V1-to-CHASM import contention, not reverse migration or a delete racing a
new import after ID reuse. Root equality does not compare every auxiliary
table. The fixture does not wait for sentinel expiration.

### Reused schedule IDs and stale deletes

Actions 52104123031 passed at `7e16cc46279287a47fa983a23f0fc6bb0a68ad96`
(artifact 17974413128, per-run IDs and errors in the job log). Dispatch
`scheduler_id_reuse` with one iteration, Go peers and Rust History. Each
case creates a paused import, commits its deletion, then reuses its business
ID and replays the original direct History DeleteSchedule exactly once.
No timeout changes or recovery retries. The earlier 52101635961 stopped
on a Go fixture error. The current pointer for schedules is in
`current_chasm_executions` by business ID, not `current_executions`.

|Ordering|Pinned Go and Rust History|Replacement|
|---|---|---|
|Replay before import|FailedPrecondition, `schedule closed`, then import OK|open and paused|
|Replay after competing imports|One OK and one AlreadyExists, then delete OK|closed|
|Replay and import released together|Both OK in this run|closed|

Go admitted B and Rust admitted A in the competing import case. Both
preserved the winner's notes. Every final SQL snapshot had exactly two
retained scheduler runs, the original closed root unchanged, the current
pointer on the replacement, zero actions and zero target executions.
The ordered after case also checked the open winner before replay.

A stale delete can close the new schedule. The request names the business
ID without an original run fence. Do not treat a replay after reuse as a
harmless duplicate. No Rust discrepancy was observed. The race accepts
only outcomes consistent with one of the two ordered controls. A caller
barrier cannot force a specific server order. This covers paused imports
and direct History calls, not active schedules or public dual-stack routing.

### Public stale deletes through Go Frontend after ID reuse

Actions 52106115145 passed at `c51f0b431e2f68d9877d961af4f959fb20b57054`
with default Rust server features and pinned Go 6f1263af4. Run 52106056760
was superseded before trials to remove an unintended optional build feature.
Dispatch `scheduler_public_id_reuse` with history_trace=true, one iteration,
Go Frontend, Matching and Worker and Rust History. Imports still use the
direct paused migration RPC. Both initial delete and one identical replay
use the public Go Frontend with client retries disabled. No deadline change.

|Replay ordering|Public result on both|History on both|Current replacement|
|---|---|---|---|
|Before reuse|NotFound for legacy scheduler workflow|FailedPrecondition, schedule closed|open, paused|
|After competing imports|OK|OK|closed|
|Concurrent with reuse, observed|OK|OK|closed|

Each side had exactly six connected Frontend-to-History scheduler deletes
at 127.0.0.1:7234, two per ID. In the after control, one import succeeded
and one returned AlreadyExists. The winning run was open before replay
and closed afterward. A stale public delete can therefore close a replacement
under the same ID. Every case retained exactly two scheduler executions,
the unchanged original closed root and the replacement as current, with
zero actions and no target rows. The race also permits the before ordering
only when the public error, internal status and open replacement agree.
The barrier does not force server ordering. No legacy schedule was created.

Artifact 17974904007 contains history-peers/{go,rust}/calls.jsonl, service
proofs, before.json, after.json and race.json mapping the IDs to outcomes.
Per-ID TSV snapshots store business ID, run ID, current run ID and hex root
protobuf. The boolean filename suffix denotes replacement closure.

## Reverse migration from a paused CHASM schedule to V1

The `scheduler_to_workflow` comparison uses pinned Go
`6f1263af4e13f70502187053004d4680d582e043` and swaps only History.
Frontend, Matching and Worker remain Go. The fixture imports a paused
hourly SKIP schedule through CreateFromMigrationState and calls History's
MigrateToWorkflow directly. Each side has its own disposable PostgreSQL DB.

Actions run 52109543188 at d4df19ee958c7f07e8e015eb8cc729c07f6188d0
passed after runner formatting (committed as a0a57aad1). Both concurrent
calls succeeded on each side. The fixture also permits a late caller to
observe the exact closed error, provided at least one caller succeeded.
The V1 start event decoded as StartScheduleArgs with the original notes,
paused state, schedule and namespace IDs, conflict token 37, a processing
watermark and zero actions. Each side retained one running current legacy
execution. Go kept 01a2b78e0ebb77aebd922579a0baa44f and Rust kept
8491443ec77f497e910dc655fc870ce0. Before and after restarting the same
History implementation, replay returned FailedPrecondition `schedule closed`.
The original closed scheduler root stayed identical with no pending marker,
and no target execution existed.

Rust persists the pre-migration pause and notes with an immediate root task.
Pending replays do not arm another task. The transfer releases its lease
before calling History, uses the CHASM run ID as the start request ID,
accepts typed WorkflowExecutionAlreadyStarted as Go does, and checks shard
ownership and the run-bound task and payload again before closing the source.
This covers idle paused schedules. It does not establish active migration,
custom search attributes, buffered or running work, prior completion payloads,
legacy workflow progress, or recovery under a different implementation.
Counting retained executions detects duplicate runs, not duplicate RPCs.

The pre-change control in Actions 52109115757 at 466f4766a passed Go and
failed Rust with two Unimplemented responses. The final paired run
52111914226 at 120c65bcf16bb0e2fae79770adf6347f1e2df1b6 passed both
normal and forced-crash cases with formatting checks and release builds.
For a second schedule an Actions-only PostgreSQL AFTER UPDATE trigger
blocked the current CHASM status change on an advisory lock. A separate
connection observed one committed running legacy run and an open paused
source with the saved original pause and notes. Killing History rolled back
the close. The pending root matched before restart. After removing the
barrier, the new process closed the same source and cleared the marker
without another migration RPC. Only then did the fixture replay the request.
Both returned FailedPrecondition `schedule closed`, retained an unchanged
closed root and one original running legacy run, and created zero targets.

| History | PID change | CHASM run | Retained V1 run |
| --- | --- | --- | --- |
| Go | 11361 to 11481 | 01a2b79d7757723faf2a3843f25a6131 | 01a2b79d780778faa4b0d40e38ea7e64 |
| Rust | 12021 to 12123 | 822ece49ddd240f18c6f95bab4ee3797 | e1ed6faac2e94ab4a694ee9163cff708 |

This is one paired iteration. The test polls database state for asynchronous
completion and does not retry a failed migration request. The production
change is isolated by `git diff 466f4766a..120c65bcf -- rust/`.

### Cross-implementation recovery at the V1 commit boundary

Actions run [52113749929](https://github.com/auenkr/temporal-rs/actions/runs/52113749929)
passed `scheduler_to_workflow_cross` at c589f58587a08780a1c9e734920f76d2e49b169b.
The matrix labels describe the starting owner. The baseline started pinned Go
6f1263af4e13f70502187053004d4680d582e043 and recovered on Rust. The Rust
History candidate recovered on pinned Go. Frontend, Matching and Worker
stayed Go. Both History executables were checked against `/proc/PID/exe`.

| History | PID change | CHASM run | Single retained V1 run |
| --- | --- | --- | --- |
| Go → Rust | 32295 → 32386 | 01a2b7b1aa237e5ba02c7953747c9571 | 01a2b7b1aab070d3aa7392fbbceb6e1d |
| Rust → Go | 32791 → 32883 | c811c8a3dc6b45f69472c21fb9147464 | f96dedaa8c2e4378baeb8a53bee5ae6c |

Each disposable database used the same close barrier as the same-owner
control. An independent read saw the committed V1 execution and pending
paused source before the kill. The pending root survived rollback unchanged.
The opposite implementation cleared the marker and closed that source before
any replay. The one explicit replay returned FailedPrecondition `schedule closed`
and left the closed root unchanged. Each database retained exactly one running
current V1 execution with its original run ID and zero target executions.

One iteration per direction covers an idle paused schedule at this boundary.
It does not count transport attempts or establish active schedule execution.
The fixture kept the original deadlines and made no production changes.

### Active reverse migration with a running workflow and deferred starts

The `scheduler_to_workflow_active` control at 58d8c11b2 in [Actions
52116971038](https://github.com/auenkr/temporal-rs/actions/runs/52116971038)
passed pinned Go 6f1263af4e13f70502187053004d4680d582e043. Rust History
rejected the export with FailedPrecondition `reverse migration requires an
idle paused schedule`. Both sides used Go to import the source in a disposable
database. Only History changed for the candidate export and restart.

[Actions 52119048344](https://github.com/auenkr/temporal-rs/actions/runs/52119048344)
passed both sides at 89b94f1e3abdd0380ecbd8f73ea4323f86a20ced. Each case
used an unpaused hourly BUFFER_ALL schedule, one real open workflow and two
deferred starts (attempt -1) in reverse timestamp order. The persisted invoker
matched the seed. The decoded V1 start input matched the complete pinned Go
CHASMToLegacyStartScheduleArgs conversion using the persisted root and generator.
This checks the original unpaused state and notes, conflict token 37, processing
watermark, recent action, running execution, NeedRefresh and both deferred
starts in enqueue order. The source stayed paused and closed with its migration
marker cleared. Before and after restarting the exporter, replay returned
FailedPrecondition `schedule closed`, the root was unchanged, the same blocker
and single V1 run remained current and running, and zero target rows existed.

| Exporter | History PID change | Retained V1 run | Running blocker |
| --- | --- | --- | --- |
| Go | 29894 → 30014 | 01a2b7d720397673881719cd430a1631 | 01a2b7d7-09cb-7a42-8665-bcf831f36f04 |
| Rust | 30474 → 30612 | 4326bc8ce94d40f2936b1a05266eb783 | 01a2b7d7-65a7-71ff-b28c-234774c796ed |

Rust now persists the migration pause, restores the original state for V1,
and splits the invoker queue into deferred work, running owners and recent
history. It excludes ALLOW_ALL runs from overlap tracking as Go does.
Unstarted work other than deferred entries remains guarded, including attempts
that could already be dispatching. Existing backfill, custom search attribute,
completion payload and cancellation/termination restrictions remain.

This was one iteration per exporter. Callback metadata was seeded on a real
open workflow. The fixture does not exercise callback delivery, completion,
subsequent queue draining, a tick during migration, or a crash during active
export. Prior crash tests used idle paused schedules. The production delta is
`git diff 58d8c11b2..89b94f1e3 -- rust/`.

### Real callback and ordered BUFFER_ALL drain after reverse migration

`scheduler_to_workflow_drain` extends the active fixture. Go imports the
unpaused scheduler with HasCallback false and attaches a real Nexus callback
via USE_EXISTING. The fixture checks standby status, request ID and exact
namespace, business ID and run from the token before export. Go exports to V1
on both sides. The baseline keeps Go History across restarts. The candidate
moves Go → Rust after V1 schedules its blocker watch, then Rust → Go while
V1 is watching the first target. Frontend, Matching and Worker stay Go.

* 52122472446 exposed an incorrect test assumption. Pinned Go
  6f1263af4e13f70502187053004d4680d582e043 defaults to the version before
  MigrationHandoffFixes. It uses the base workflow ID and nominal UTC time
  truncated to seconds. The worker log showed the timestamped target.
* 52124625340 passed Go. Matching reported Unimplemented `unsupported callback
  tree or task` when Rust loaded the blocker. Its task poll timed out. Rust also
  dead-lettered an unhandled scheduler transfer. Rust now recognizes an already
  satisfied scheduler.callbacks task using Go's needsCallback predicate. Real
  outstanding reattachment remains unsupported. The normal build validates a
  persisted options-update attachment, one callback, exact key and envelope,
  namespace, request and scheduler root run. New registration remains gated.
* 52128149037 drained both queues but diagnostics showed Go changed the closed
  invoker and Rust merely acknowledged delivery. Rust now records the exact-run
  completion without updating a replacement current pointer or arming new work.
* [52130828202](https://github.com/auenkr/temporal-rs/actions/runs/52130828202)
  at 6aaa5ed4aaa94f35ba0ab05299b95aabc74941d6 passed the stronger check on
  both sides. The callback succeeded once. The entire persisted invoker matched
  before drain and after handback. The tracked blocker moved behind the pending
  entries with its history close time and completed status. Both attempts became
  zero and the first desired time matched that close time. The source root stayed
  closed and unchanged, and the same single V1 run remained current. Replay
  returned FailedPrecondition `schedule closed` before and after takeover.

V1 WatchWorkflow drives the queue separately from the retained CHASM callback.
Both sides observed watcher events 8 and 19. There were zero targets before
blocker completion and one before and after the second swap while target one
was open. Both workflow tasks completed and both exact runs returned success.
Exactly two executions remained, in reverse nominal timestamp order.

| History | V1 run | First target run | Second target run |
| --- | --- | --- | --- |
| Go | 01a2b82ac80075f8804ddf4c92939b0c | 01a2b82addbe765c83a988b59e9c39e7 | 01a2b82af3037003ba1dfeae86bb4652 |
| Go → Rust → Go | 01a2b82b39d97cf6a840492c95eaca25 | d1327c62ab2b492ab56804aa12d39a4b | 01a2b82b6dcc7a238fc37e1748565b71 |

The mixed run used History PIDs 11485 → 11601 → 11740. No Rust task failure
or DLQ enqueue appeared in the final artifact. Both worker logs showed transient
WatchWorkflow Unavailable during swaps and the existing activity retry policy
recovered. No fixture retries of failed writes or deadline changes were added.
One iteration per side covers a successful no-result blocker and two deferred
starts. It does not cover failed blockers, Rust attaching a new callback,
version 13 target naming, a mid-export crash or uninterrupted watch RPCs.
Production delta `git diff c4ea9738c..6aaa5ed4a -- rust/`.
