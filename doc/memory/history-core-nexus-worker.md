# Workflow Nexus operations on same-namespace worker queues

[Actions 53153373943](https://github.com/auenkr/temporal-rs/actions/runs/53153373943)
passed at dd6c3d6f68a8fc33b77c577496f76a4bb9bc563f against Go
6f1263af4e13f70502187053004d4680d582e043. Dispatch history-direct-reapply
with nexus_rejections=delivery. This checks formatting without editing the
build inputs. The earlier [53152697932](https://github.com/auenkr/temporal-rs/actions/runs/53152697932)
formatted on the runner and did not yet exercise cancellation retries or
synchronous success.

The fixture uses real Go Frontend and Matching, disposable PostgreSQL, a
new worker endpoint and separate workflow and Nexus queues per case. No
external endpoint is contacted. A raw poller responds through Frontend.
Async completion uses the actual worker callback token on the loopback
History CompleteNexusOperation RPC, not an HTTP callback. Matching dispatch,
worker polls and endpoint registration are dependencies, not evidence for
Rust Frontend or Rust Matching. Neither service was changed.

* Go and Rust each completed a synchronous operation with the original
  payload, scheduled ID 5 and request ID, then scheduled a workflow task.
* Both Go→Rust and Rust→Go retried a worker UNAVAILABLE response with
  unchanged request ID and payload, accepted async start, then changed
  History owners at next event 8. The old process exited first. The
  replacement verified unchanged execution data/version and a higher
  shard range. The four observed range transitions were 2→3→4→5→6.
* In normal delivery the workflow task completed at 9, cancel request 10
  referenced 5, the worker rejected the first cancellation as retryable,
  and the second had the same token and attributes. Cancellation ACK 11
  referenced 10. This is not an operation terminal event: successful
  completion still applied once, with 13 events total.
* In the race, completion arrived while the workflow task was started.
  The command still recorded cancel request 10 before buffered completion
  11. Only a terminal event matching the scheduled ID permits this missing
  operation case. Both owners ended with 12 events. Both scenarios rejected
  duplicate completion with NotFound and unchanged full history. The four
  earlier invalid command histories also survived Go takeover unchanged.

The Rust command path uses existing legacy HSM event application, task
generation, operation timers, retry state and callback handling. Endpoint
resolution scans version-consistent persistence pages by name; delivery
rechecks the ID and requires a worker in the caller namespace. This is not
the Go cached endpoint registry. System, external, cross-namespace and
nonempty-header scheduling, CHASM workflow rollout, and unresolved older
cancel IDs without matching buffered evidence remain guarded. No CHASM or
replication runtime changes. This does not prove every terminal failure,
deadline, callback transport, or a handoff while a retry timer is pending.

## Cross-namespace worker follow-up

[Actions 53155596230](https://github.com/auenkr/temporal-rs/actions/runs/53155596230)
passed at 4586d706bd55c3f757721dbc19757c7c943ad753 against the same Go pin.
Use history-direct-reapply with nexus_rejections=delivery-cross. This
supersedes the same-namespace restriction above for worker targets only.
Go's endpoint registry resolves names cluster-wide. Rust History now accepts
a nonempty worker namespace ID and queue, retains the endpoint ID on the
scheduled event, and resolves the current spec again at delivery. Matching
uses the target namespace. The existing registration, active-cluster and
DispatchByEndpoint authorization checks still apply. External targets remain
guarded even if a worker endpoint is replaced under the same ID.

The isolated worker namespace was registered separately from the source.
Six source-side negative polls on the same queue names returned no tasks;
the workflow was not visible in the worker namespace. Real worker polls
and responses used only the target namespace. Async callback references
retained the source namespace ID, workflow, run and scheduled request ID.
The [first fixture](https://github.com/auenkr/temporal-rs/actions/runs/53154331732)
used a two-second deadline and Go Frontend refused the poll before dispatch.
The passing control uses a 20s deadline and cancels after two seconds,
rejecting early returns, unexpected statuses or any delivered work.

Same-namespace and cross-namespace each passed synchronous success on both
owners and four sequential replacements (both directions with ordinary
and buffered completion). The retry and duplicate checks above still apply:
13 events after cancellation retry and ACK, 12 in the buffered race. Both
owners rejected a missing endpoint with InvalidArgument and a durable bad
schedule failure followed by a new workflow task. All four earlier rejection
histories survived takeover. The fixture uses Go Frontend and Matching with
loopback traffic and permissive auth. It does not test denied authorization,
namespace deletion mid-operation, retargeting or Rust peer implementations.

## Worker endpoint revisions and configured policy

Use the opt-in `delivery-policy` choice in `history-direct-reapply.yml`.
Pinned Go 6f1263af4 resolves the endpoint ID at invocation and cancellation
in `service/history/hsm/nexusoperations/executors.go`. Frontend resolves the
current worker namespace and queue in `nexus_operation_http_handler.go`.
Both start and cancel call `interceptRequest` in `nexus_handler.go` even
when the target namespace equals the workflow namespace. Rust already
reloads the worker by ID. Its direct Matching path now checks authorization
on every classic workflow dispatch, including retargets back to the source.
The standalone policy and external endpoint guards are unchanged.

Only the Actions fixture pauses lookup, using a Go overlay and a temporary
Rust build edit. A scheduled operation points at a source queue. After
observing the lookup barrier the harness moves the endpoint to a separate
worker namespace, then back to a fresh source queue before failing start
attempt one. After History replacement it moves to another worker queue
for cancellation and back to another source queue for the cancel retry.
Each response uses the original poll namespace. The same endpoint ID reaches
version five. The operation keeps its original scheduling link, request ID,
source completion reference and token. Duplicate completion leaves the
13-event history unchanged. Empty polls are bounded observations.

[Run 53157042300](https://github.com/auenkr/temporal-rs/actions/runs/53157042300)
at `336db69513cd400440413786e3e699b88be645d6` reached version five both
ways. Go recorded a terminal UNAUTHORIZED handler failure with message
`permission denied`. The first Rust policy probe raced membership. Wait
for a workflow history read after each replacement before issuing commands.
The policy phase uses the default authorizer and mapper with ephemeral
fixture keys for the harness. The worker dispatch has no caller credentials.

[Run 53157742844](https://github.com/auenkr/temporal-rs/actions/runs/53157742844)
passed at `c52a9b2a73e04351c1fa21f22d92f30f0ca63a1e`. Both History owners
recorded the same denial for same- and cross-namespace starts, linked to
schedule 5 with a new workflow task at 7 and no worker delivery. Both
retarget sequences passed with empty polls on all five queues after
completion. Synchronous success and buffered completion (12 events)
also passed in both namespaces. This covers cancellation under permissive
policy. Denial during cancellation, endpoint deletion, HTTP callback
ingress and Rust Frontend or Matching remain untested here.

## Endpoint deletion and cancellation denial

[Actions 53158906991](https://github.com/auenkr/temporal-rs/actions/runs/53158906991)
passed `delivery-loss` at `147bd5a68e8d98e60980e6355cfad2729ca9ce80`
against Go 6f1263af4. All four cases passed Go to Rust and Rust to Go.
The policy and retarget controls above ran in the same job.

* Delete by ID and version while lookup is held, or after receipt of the
  first start before responding UNAVAILABLE. Both owners recorded NOT_FOUND
  with message `endpoint not registered` linked to schedule 5 and its
  request ID. All seven events survived replacement unchanged. Dedicated
  two-second polls found no task before or after replacement.
* After async start and sequential takeover, delete while the cancel task
  is held and fail that attempt with UNAVAILABLE. The retry fails with
  NOT_FOUND. For the policy case switch to configured default authorization
  after async start and before takeover. Cancellation fails with UNAUTHORIZED
  and `permission denied`. Neither case delivered another task during the
  observation window.
* Both failures produce an ignorable cancellation failure at 11 linking
  schedule 5 and request 10. Delayed success via the original completion
  reference still closes the operation. Duplicate completion returns
  NotFound and the 13-event history remains unchanged.

No runtime divergence was observed. Deletion followed by same-name
recreation with optional name fallback, HTTP callback ingress and Rust
Frontend or Matching remain outside this comparison. See
[rebuild inventory](history-core-rebuild-transitions.md) for the next gap.

## Same-name recreation and public completion

Dispatch `history-direct-reapply.yml` with `nexus_rejections=delivery-recreate`.
Both matrix jobs use isolated PostgreSQL, Go Frontend and Matching, and
sequential History owners. The Go pin is 6f1263af4. In
`service/history/hsm/nexusoperations/executors.go`, both invocation and
cancellation call `lookupEndpoint`. Only an ID lookup returning NotFound
permits a lookup by scheduled name. The workflow namespace controls
`nexusoperation.enableEndpointNameFallback` (default true). Rust already
declared this key but treated a missing ID as terminal unconditionally.
The classic workflow path now shares scheduling's versioned page scan
and applies the existing worker, active namespace and authorization checks
to the resolved spec. The scheduled event keeps its original endpoint ID.
Standalone delivery still uses only its ID. No external targets are enabled.

The fixture changes the ID, queue and namespace while holding the first
lookup, while holding the lookup after a retryable start response, or while
holding a cancellation task before a retryable response. Responses go back
to the namespace that issued the poll. In strict mode only the source
namespace `restore-nexus-strict` disables fallback. The worker namespace
keeps the default. Empty polls on the retired queue and the replacement
queue in the wrong namespace are bounded observations.

For async starts, keep the worker's callback token across replacement.
After cancellation ACK or failure, POST binary/plain as application/octet-stream
to the loopback Go Frontend. The worker namespace path must reject the token
(400), the workflow namespace path must accept it (200), and the unscoped
duplicate must return 404 with unchanged history. This exercises public
ingress using the captured token. The worker does not follow a callback URL.

[Actions 53256306417](https://github.com/auenkr/temporal-rs/actions/runs/53256306417)
passed at `3f5f4bb4f814cc8a78dd1c2affe205db4f3d718b`. All three timings
passed both ways in both modes. Default routing delivered on the replacement
queue, including the cancel retry. Strict starts failed with NOT_FOUND and
seven events survived takeover unchanged. Strict cancellation recorded an
ignorable NOT_FOUND linked to the request. All eight async cases ended with
13 events and exactly one completion. The earlier
[run 53256146820](https://github.com/auenkr/temporal-rs/actions/runs/53256146820)
at `6911a62ebb108092002666015439b3a7e64b1957` replaced before responding
to the first start and applied strict mode globally. Neither run replaced
History mid-backoff or exercised Rust Frontend or Matching.

## Public callbacks with replacement during both backoffs

Use `nexus_rejections=delivery-backoff` in `history-direct-reapply.yml`.
Each job has a private cluster pair and database. Active Frontend and
Matching start on pinned Go. After the initial direct reapply checks,
keep both, switch only Frontend, switch only Matching, or switch both
to Rust for the Nexus cases. Stop and reap each old process first. Go
Worker shares the initial Go Matching process, so relaunch it separately
when replacing Matching. Verify the executable paths before each case.

[Run 53258613633](https://github.com/auenkr/temporal-rs/actions/runs/53258613633)
at `30d13bd2102f249dd65df9829442dec502ee1ae3` passed Go, Rust Frontend
and both Rust peers. With Go Frontend and Rust Matching the first mutation
hit a refused connection on 7235. Wait for DescribeTaskQueue on a dedicated
Nexus queue via Frontend. ListNexusEndpoints reads persistence directly
in Go and does not establish Matching readiness.

For each direction, read the operation or its `nexusoperations.Cancelation`
child in SQL after UNAVAILABLE. Attempt one must be backing off and the
persisted deadline must reflect the 12s fixture interval with up to 20%
downward jitter. Recreate the endpoint with another ID and queue before
each takeover. Require identical execution bytes, unchanged record version,
increasing shard range and a poll started before the deadline. Measure
delivery at the poll response, allowing zero to five seconds after the
persisted deadline. This bounds observed delivery, not internal enqueue time.
The first handoff occurs at next event 6, the reverse at 11, and the last
at 14 after completion. The second case reverses all three directions.
The public requests always use loopback Frontend and the real worker token.
The negative queue polls are sequential and bounded.

[Run 53260939461](https://github.com/auenkr/temporal-rs/actions/runs/53260939461)
at `537e3b2e93d03305b41825ca2d6d62107ef02102` exposed an incorrect
fixture expectation and was canceled. The cancellation ACK at 11 is
ignorable for older SDKs but triggers a workflow task at 12. Delayed
completion is 13. Both owners follow this ordering.

[Run 53262146520](https://github.com/auenkr/temporal-rs/actions/runs/53262146520)
passed all four peer configurations at
`4b4ef098d055ac38567e3e299cb5c360fe3898ee` against Go 6f1263af4.
Eight cases made 24 sequential History replacements. All 16 retry
responses arrived 7.7–251.6 ms after their deadlines. Wrong namespace
returned 400, scoped completion 200, unscoped duplicate 404 and scoped
duplicate after the final replacement 404. Each complete 13-event
history survived unchanged. No additional runtime fix was indicated.
These are loopback results with permissive auth, a Go Worker, successful
async operation callbacks and clean stops. They do not establish crash
recovery, denied callbacks, TLS, or failure/cancellation callback parity.

## Asynchronous failed and canceled callbacks

[Actions 53266197016](https://github.com/auenkr/temporal-rs/actions/runs/53266197016)
passed `delivery-backoff` at `b74eff68a15ffbe3629b2b3503e299304e4d4c66`
from `70177dbc361f32562c5b5fff454fad6e00cfc61c` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Each Go/Rust Frontend and
Matching pairing ran both handoff directions for failed, canceled and
successful operations. The 24 cases made 72 sequential History replacements.
All 48 start and cancellation retry responses arrived 9.14–63.59 ms after
the persisted deadlines, with same-name endpoint recreation in each backoff.

The plain failed callback preserves a message-only cause. The canceled
callback carries a Nexus OperationError with `unwrap-error=true`. History
uses its nested message and adds CanceledFailureInfo. Both results matched
the complete expected event attributes, including the Nexus failure wrapper,
original endpoint name, operation token and legacy ID, schedule 5 and request
ID. ACK 11 triggered workflow task 12 before the single terminal event 13.
The operation subtree, including cancellation retry state, was absent from
SQL at next event 14 before and after takeover. Worker namespace returned
400 and source returned 200. Unscoped duplicate before takeover and scoped
duplicate after takeover returned 404 with identical full histories.

No additional runtime divergence surfaced. This covers clean stops and
delayed callbacks under permissive loopback auth. It does not exercise
crash recovery, callbacks arriving during backoff, malformed failure data,
conflicting duplicate outcomes, TLS or authorization denial.

## Callback during start or cancellation backoff

Use `delivery-conflict` in `history-direct-reapply.yml`. The baseline
[job 164984939827](https://github.com/auenkr/temporal-rs/actions/runs/53275203240/job/164984939827)
at `3d5300a04745768ab24bb0b97bc4fc36459fad90` showed that Rust recorded
the start token at event 6 but omitted the token and legacy operation ID
from failure 7. Remaining baseline jobs were canceled. Go 6f1263af4 uses
the cached operation mutated by `fabricateStartedEventIfMissing`. Rust
held an earlier snapshot. Refresh the operation after applying that start
for unsuccessful completions so both fields reach the failure wrapper.

[Actions 53275325769](https://github.com/auenkr/temporal-rs/actions/runs/53275325769)
passed `2a62d54444431cc4d45ea27d68a42a96580fd111` on all four Go/Rust
Frontend and Matching pairings. Each job ran three winning outcomes in
both backoff phases and both History directions. Each of the 48 cases
used three sequential History replacements. The first follows a durable
retryable failure, a scheduled timer matching the retry deadline and a
same-name endpoint recreation. The replacement accepts the original
callback before that deadline. A worker-namespace request returns 400.

* During start backoff the callback supplies the missing start at 6,
  followed by terminal 7 and workflow task 8. During cancellation backoff
  request 10 is followed by terminal 11 and workflow task 12 without ACK.
* Each winner receives one identical and two conflicting replays via the
  unscoped path. The predecessor takes over again before the deadline and
  receives the same three replays via the source namespace path. All 288
  return 404. Each check compares the complete history and confirms that
  the operation subtree and all mutable-state timer groups are gone.
* A private poll on the new queue spans the original deadline plus two
  seconds. A final takeover verifies the history and SQL state again.
  Bounded polls also check the retired and wrong-namespace queues. These
  checks do not assert physical removal of stale queue rows, concurrent
  callback races, process crashes, authentication denial or external URLs.

[Regression run 53279303567](https://github.com/auenkr/temporal-rs/actions/runs/53279303567)
passed `delivery-backoff` on the same code SHA. All 24 delayed completion
cases still passed with the added checks for a scheduled retry timer before
replacement and empty mutable-state timer groups after completion.

## Committed callback with a lost HTTP response and History restart

[Actions 53283644421](https://github.com/auenkr/temporal-rs/actions/runs/53283644421)
passed `delivery-recovery` at `6cf0c2dfc7cdd22199ae8b71614ea270fcb294f7`
from `2c6440e96455bb9f4f62263bbb80ed8876fbe279`, comparing pinned Go
`6f1263af4e13f70502187053004d4680d582e043` with Rust. All four Frontend
and Matching combinations passed both History directions, start and cancel
backoff, and failed, canceled and successful winners (48 cases). No Rust
behavior change was needed.

* The fixture recreates the same-name endpoint and replaces History during
  durable backoff. It checks the new worker namespace is rejected (400).
  A loopback proxy forwards the source namespace POST to the real Frontend,
  waits for HTTP 200 and aborts the downstream response. The sender sees EOF.
* Before killing History, the fixture reads the terminal history and checks
  the SQL next event ID (9 or 13), absent operation subtree and empty timer
  groups. It waits for SIGKILL termination before launching the other binary.
  A fresh PID and higher shard range must preserve execution bytes and version.
  The new owner handles an identical and two conflicting replays through
  each of the unscoped and source namespace routes (288 total HTTP 404s).
  Full history and terminal SQL checks run after each replay.
* Decode `timer_tasks.data` as `TimerTaskInfo`. Match the run, state machine
  timer type and retry deadline rounded to the next millisecond to exclude
  schedule-to-close. The same positive task ID must exist before completion
  and after restart and replays, still before the deadline. A private poll
  spans the deadline plus two seconds. The fixture allows another 20 seconds
  for the matching row to disappear, then checks history and SQL again before
  and after a final sequential replacement. Only this mode sets the timer
  checkpoint interval to 1s. This checks eventual removal, not default latency.

The failure is on the public HTTP return path after Frontend success. History
is the only process killed. This does not simulate a crash during commit,
concurrent deliveries, Frontend failure or an external endpoint. Negative
polls are bounded and use dedicated synthetic queues on the isolated runner.

## Concurrent valid public callbacks with a single History owner

[Actions 53287413732](https://github.com/auenkr/temporal-rs/actions/runs/53287413732)
passed `delivery-concurrent` at `452324168a6da56fdff6cca952e9ae256a1236d2`
from `1b8e30deb984fc56eae31bd9bf00358538436ed1`. The pinned Go revision
was `6f1263af4e13f70502187053004d4680d582e043`. No Rust change was needed.

For each start or cancellation backoff, stage four source namespace POSTs
on separate loopback TCP connections with the same valid callback token.
Send success, failure, cancellation and a duplicate, rotating which outcome
is repeated. Hold the last body byte of each request until all four are
ready, then release together. Read all responses before changing owners.
Go takes HSM write access in `CompletionHandler.Handle`. Rust acquires the
workflow lease in `complete_nexus_operation`. Both accepted one outcome
and rejected the others as missing.

All four Frontend and Matching combinations passed with both Go and Rust
History owning the race (48 races, 192 POSTs). The logs show 20 success,
16 failure and 12 cancellation winners with HTTP 200 and 144 HTTP 404s.
The sole terminal event had to match the accepted payload, with one new
workflow task and no live operation or mutable timer group. After SIGKILL
and a sequential takeover, all 288 scoped and unscoped replays returned
404 with unchanged history. Private polls across the retry deadline and
on retired and wrong-namespace queues observed no duplicate dispatch.
The original retry row disappeared and a final takeover preserved history.

The release synchronizes client writes. It cannot prescribe server-side
ordering or force simultaneous entry into History. Counts describe this
run only. The dedicated polls are bounded, the timer checkpoint interval
is 1s, and this mode receives all responses before the crash. Use the
separate `delivery-recovery` mode for a dropped HTTP response.

## Normal-build workflow cancellation and the system registry

[Actions 53291399854](https://github.com/auenkr/temporal-rs/actions/runs/53291399854)
passed `delivery-cancel` on `149aaf36daf864f4720015d676f5027accb77fcc`
from `10225779cac645ee8ae6ce87d90b66c8b4da328c`. Normal server builds
used Go `6f1263af4e13f70502187053004d4680d582e043` and Rust without
lookup overlays. Go Frontend and Matching served dedicated loopback queues.

The readiness audit's `HistoryService.CancelNexusOperation` goes to the
system registry. Pinned Go registers only `SignalWithStartWorkflowExecution`
via `NewSyncOperation` in `go/chasm/lib/workflow/nexus_service.go`. Rust's
validated `Unknown` response matches that production surface. With the
worker token, the fixture probes the worker service, an unknown operation
on the system service and the registered synchronous operation twice each,
before and after each of six sequential History replacements. All 72 calls
matched the exact Go `NOT_FOUND` or `NOT_IMPLEMENTED` handler messages.
Each group preserved SQL execution bytes, record version and next event ID.
There is no positive asynchronous system registration in this pin. Standalone
operation cancellation uses a separate RPC and is outside this comparison.

Workflow command cancellation goes through `Commands::cancel_nexus` and
classic HSM delivery in the normal build. The previous guard returned
`NotPorted` when an older scheduled ID had no operation. Follow Go's
`HandleCancelCommand` by checking the operation and matching buffered
terminal event. Missing or already closed operations now fail the workflow
task with `BadRequestCancelNexusOperationAttributes`. Other HSM read errors
propagate. The retained closed-node branch follows source behavior and the
fixture exercises the ordinary removed-node case.

* Both owners accepted cancellation with scheduling in one workflow task
  (request 6 before async start 7, ACK 9), and after start (request 10,
  ACK 11). The worker received the accepted token. The successor rejected
  the duplicate command with `InvalidArgument` and the exact Go message.
  A public canceled callback still terminated the operation once.
* Both owners rejected a fresh command after a terminal callback for ID 5.
  The failure history survived replacement. All six cases checked for
  extra delivery with a bounded two-second poll on their own queue.
* [Initial fixture 53290396876](https://github.com/auenkr/temporal-rs/actions/runs/53290396876)
  counted the retry schedule after a failed workflow task as durable. Public
  history exposes this transient schedule. Its ID is the next durable ID,
  reused by a later terminal callback. The passing fixture checks both.
* [Delivery regression 53290441316](https://github.com/auenkr/temporal-rs/actions/runs/53290441316)
  passed `fefab3a7725911ebfb573524d78cb75659aadc0d` with the same Rust
  change, including matching buffered completion and cancellation retry.

## Cumulative cancellation handoff for integration

Use the cumulative delta from `10225779cac645ee8ae6ce87d90b66c8b4da328c`
through the tip of `t3/nexus-standalone-cancel` when the integration tree
already includes the concurrent callback work. If it already includes
`ee535bf66a2bbd73a974a627772c0a57e0cb3c46`, apply only the subsequent
standalone delta. The two branches are stacked. Check for equivalent
integrated changes if earlier ranges were squashed.

Keep these pieces together when resolving overlapping edits.

* `fefab3a77` changes normal History command handling in
  `rust/crates/temporal-history/src/engine/commands.rs` and introduces
  `delivery-cancel`. Keep the matching buffered terminal exception and
  earlier endpoint fallback and token fixes. `9f50c980c` adds system RPC
  controls and `149aaf36d` corrects the transient retry assertion.
  `ee535bf66` records the evidence. The focused comparison
  [53291399854](https://github.com/auenkr/temporal-rs/actions/runs/53291399854)
  passed `149aaf36d` and the delivery regression
  [53290441316](https://github.com/auenkr/temporal-rs/actions/runs/53290441316)
  passed `fefab3a77`. Both include the same Rust change.
* Preserve both choices, environment gates and proof checks in
  `.github/workflows/history-direct-reapply.yml`. The classic command
  path uses `evals/cmd/evals/history_direct_reapply.go` and
  `history_reapply_nexus{,_cancel}.go`. Standalone reuses the peer setup
  in `history_reapply_nexus_backoff.go` and adds
  `history_reapply_nexus_standalone.go`. Keep the four peer combinations,
  transition history for standalone and the independent update-delivery
  setting. Preserve other workers' workflow choices and checks.
* On the integrated SHA run the Actions workflow with `nexus_rejections`
  set separately to `delivery-cancel`, `delivery` and `delivery-standalone`.
  Confirm the existing four rejection histories on each applicable job.
  The system registry rejection, workflow cancellation command and public
  standalone cancellation are separate contracts.

### Standalone public cancellation evidence

[Actions 53295135730](https://github.com/auenkr/temporal-rs/actions/runs/53295135730)
passed `delivery-standalone` at `473cc6e5198ab100c2ffd25009941b4e24e869f5`
against Go `6f1263af4e13f70502187053004d4680d582e043`. Each Frontend and
Matching combination passed eight cases across the two History takeover
directions. All 32 cases used an isolated worker endpoint and queue. The
old History process exited before the next started. Verify both binaries,
new PID, increased shard range and unchanged execution, current CHASM
pointer and node rows across replacement.

* `before` requests cancellation while the worker holds the start task and
  repeats the ID before returning a token. `after` requests cancellation
  after the token is visible. Each hands off after the cancel ACK with the
  operation still running. `closed` hands off after a successful callback
  despite an earlier cancel ACK. `late` completes without prior cancellation
  and checks rejection on both sides of takeover.
* The normal public `RequestCancelNexusOperationExecution` path forwards to
  `RequestCancelNexusOperation`. Go `Operation.RequestCancel` and Rust
  `request_cancel_if_new` check the original request ID before terminal
  status. Same-ID requests with a different reason returned OK and retained
  the original reason and one successful attempt. Current and explicit run
  selectors agreed. Conflicts on open operations returned `FailedPrecondition`
  with `cancellation already requested with request ID <original>`. Fresh IDs
  after completion returned `FailedPrecondition` with `operation already
  completed`, even when no cancellation had been requested. Each rejection
  left the SQL snapshot unchanged. Accepted replays may advance metadata.
* The loopback callback returned 200 and Describe retained the successful
  result. A final two-second poll per queue observed no extra dispatch.
  No standalone Rust divergence was observed. Coverage is limited to
  orderly replacement, worker endpoints in the same namespace, successful
  async completion, transition history enabled and bounded negative polls.
  These cases do not interrupt a live worker RPC or test external targets.
