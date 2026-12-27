# Workflow heartbeat notification delivery probe (baseline divergence confirmed)

`t3/history-heartbeat-dispatch-probe` builds on the ordinary-start capability
candidate 57a01519, not the cancellation branch. The baseline excludes the
sender. The preparation branch is not a push trigger. A single push to
`t3/history-heartbeat-dispatch-run` runs the pair;
do not also dispatch the capability-only caller.

Pinned Go 6f1263af: `service/history/workflow/context.go:1127` checks new
buffered events after an active write succeeds. `workflow_heartbeat_notification.go`
lines 34-48 and 107-157 select a started task's first eligible buffered input,
excluding already buffered eligible inputs and pending Updates. A signal
qualifies. History builds the current task token from persisted start identity,
clock, time, attempt and version (`common/tasktoken/token.go:42`); an empty
control queue skips delivery. Rollout is rechecked at send. Defaults: 0%
and 600ms per namespace. `common/dynamicconfig/rollout.go:18` uses FarmHash
Fingerprint32 of namespace + NUL + workflow ID against a percentage threshold
for intermediate values. Endpoints 0 and 100 bypass hashing.

Go sends ExecuteCommands asynchronously after commit through DispatchNexusTask
with a detached context and namespace deadline, not a durable outbound task.
Matching reserves `matching.latencySensitiveMinDispatchTimeout` (default 100ms)
for worker commands. Result classification distinguishes RPC deadline, Matching
timeout, invalid payload and a single typed worker result. An accepted result
acknowledges the notice, not task completion. No later signal retries the first
attempt on that task. Baseline Rust registers both namespace keys but has no equivalent
History sender; ordinary control queue persistence alone cannot deliver WHN.

`history_heartbeat_dispatch` runs four cells per owner: rollout 0/100 crossed
with capability false/true, cancellation disabled. A build-only Go Matching
overlay prints control poll ingress and dispatch queue/deadline, never tokens.
Require poll ingress before two distinct signals on one outstanding task.
Only capable 100% should receive an exact execution and byte-identical token,
acknowledge OUTCOME_ACCEPTED, and show one send with the configured 2s deadline
(700–2100ms remaining tolerance). Suppressed cases require no send and no
poll completion over 2.5s. Check two ordered signals, linked close and no
category-7 inserts for the workflow. Go runs first on fresh PostgreSQL; only
History varies. Artifact `history-heartbeat-dispatch`. No eager, Update,
intermediate rollout, timeout-failure, long-term absence or metrics claims.

## Baseline and sender candidate

Baseline 52069684680, job 161001392990 at 91610617deddffe4ad68401e394cedf9dcc60dbe:
the coordinator reported that pinned Go History passed. Rust History failed
`whn-enabled` with capability true: missing eligible heartbeat notification.
Each of the other three Rust controls had zero sends, two signals and zero
outbound tasks. Verification combines sender 06888350 and write regression
1cb2db6f with unchanged comparison assertions. The coordinator confirmed
Go History, Rust History, reload and rollback steps passed in Actions
52070859606 at c3548f66. This does not establish the later fault, recovery
or additional buffered-input cells.

The candidate uses the successful active Lease::persist update as its commit
boundary. HistoryBuilder::finish appends newly buffered events after the old
buffer; only a first eligible index inside that suffix can trigger a send.
A current-version unsent Update suppresses a later signal. The complementary
Update path schedules notification on clean lease release only for a transition
to unsent input with a started task and no earlier eligible event. Failed or
abandoned leases do not run that release hook. Update delivery itself is not
covered by this signal-only pair.

Ordering review (source only): `shard/write.rs` propagates `write.finish`
errors before returning a written update. `workflow/cache.rs` waits for that
result, successor handling, `record_write` and commit effects before calling
the event hook. A failed CAS, timeout reported as failure, passive write or
snapshot cannot trigger it. A lease marked for Update notification skips the
event hook; consuming release checks for dirty state before notifying once.
`engine/signal.rs` skips a remembered nonempty request ID before persistence.
Even a distinct second signal sees the earlier eligible buffered prefix after
reload. This is best effort, not durable exactly-once: a lost commit response
or crash before dispatch can leave a committed input with no notification.
The probe does not inject these failures or replay a duplicate request ID.

The server snapshots the current token, applies namespace rollout with the
existing gradual::rollout_accepts helper and dispatches one detached Matching
RPC with both request and local deadlines. Only the request encoder is shared
with persisted worker commands. No cancellation setting, retry loop, SQL task
or eager-start changes. A focused Rust test also exercises multiple buffered
signals, cache reload and flush. The paired scenario and assertions are unchanged.

## Failed-write regression (passed in 52070859606)

`t3/history-heartbeat-write-regression` builds on 06888350 without changing
production code. `heartbeat_failed_write_rolls_back_before_retry` uses the
shard fake store's one-shot update conflict before mutation application. It
requires one rollback, zero notifications and no buffered row, then a fresh
lease at the original record version. Repeating the same signal ID must
advance the version once, persist one buffered batch and notify exactly once
before release, with no additional callback at release. This exercises the
cache hook, not Matching delivery or an ambiguous post-commit timeout. The
heartbeat Actions selector checks the named test and captures `rollback.trace`.

## Failure isolation controls (passed in 52071197225)

Run 52070859606 at c3548f66 was queued without these controls. The separate
`t3/history-heartbeat-failure-run` branch runs the unchanged 3abce89f controls
on push, independently of the original verification. Run 52071197225 at
4e64a7d1 was confirmed passed by the coordinator for both the Matching stall
and Unavailable controls. Combined verification 52073031671 was running at
e9ce6140; the isolated result is not evidence of a combined pass.

Pinned Go `workflow_heartbeat_notification.go:227` detaches cancellation,
then bounds the RPC by the namespace timeout. Deadline exceeded and a Matching
request-timeout response map to `dispatch_timeout`; other RPC failures such as
Unavailable map to `dispatch_error`. Rust `services/history/heartbeat.rs`
spawns a detached task with a tonic deadline and local Tokio timeout and maps
these cases the same way. Neither sender explicitly retries; the Go client
bean/factory and Rust `temporal-client` bean/factory use routed, metered clients
without the optional retry wrapper. Count actual Matching ingress independently.
Go can report `internal_error` obtaining the client in the goroutine; Rust
obtains the shared client during History startup. Injecting a live handler RPC
failure does not cover missing resolver/client construction or a peer outage.

The Actions-only Matching overlay reserves two unique enabled control queue
prefixes. `stall-` waits for RPC context termination; require the signal to
return faster than the measured stall and verify bounded elapsed time and
ingress deadline. `unavailable-` returns gRPC Unavailable before engine dispatch.
After each fault marker, send a second signal on the same started task and
require just one ingress, no poll completion over 2.5s, both signals in the
linked completed history and no outbound insert. These are behavioral checks,
not metrics assertions or coverage of an in-band Nexus timeout response.

## Client construction versus recovery (source inspection only)

The apparent per-send initialization difference is not a demonstrated runtime
gap in the standard service graph. Pinned Go `service/history/fx.go:314` takes
`HistoryEngineFactoryParams` (`history_engine_factory.go:31`), which requires
both raw and retrying Matching clients. `common/resource/fx.go:336` resolves
the raw client from the bean before an engine can serve. The WHN goroutine's
`shard/context_impl.go:2448` lookup hits that same bean's cached raw client
(`client/client_bean.go:142,236`). The `internal_error` branch could be
exercised by a substitute shard or bean, not by ordinary host loss. Rust
`services/history/transfer.rs:224` already requires `shared.matching()` before
`services/history.rs:175` clones it for WHN. `temporal-client/src/bean.rs:124`
caches it for the service lifetime. Neither path adds a WHN startup dependency.

- Missing resolver registration: Go `common/membership/ringpop/monitor.go:520`
  and `static/monitor.go:56`, Rust `temporal-membership/src/monitor.rs:496`
  report unknown service. Client construction then fails during service wiring,
  not on the first eligible signal. This is distinct from zero live peers.
- Registered resolver with no hosts: Go `client/matching/client.go:197` routes
  before obtaining a connection (`client/clientfactory.go:258` insufficient
  hosts); Rust `temporal-client/src/matching.rs:264` returns Unavailable on an
  empty lookup. No handler ingress is necessary for a dispatch failure. This
  does not imply unrelated workflow polling can succeed during an outage.
- Shard reacquisition reuses service clients. A later eligible task can route
  against refreshed membership; recovery does not replay a dropped notice for
  the old task. A process restart repeats service wiring. The injected RPC
  errors exercise neither membership churn nor process restart. To test actual
  recovery, isolate WHN routing after a task starts, restore it, then require
  delivery for a newly started task without replaying the first notification.

## One-shot Matching RPC recovery (passed in 52071734801)

Coordinator confirmed the isolated pair at cc833a14 passed. This is a
one-shot handler fault, not process restart or service discovery recovery.

`t3/history-heartbeat-recovery-run` triggers the unchanged 82f2a753 fixture
independently of the earlier dispatch and failure-control runs.

`t3/history-heartbeat-recovery` extends the paired fault fixture without
changing the pending runs. For a unique `recover-` queue the runner overlay
rejects only the first dispatch with Unavailable before normal ingress logging.
All later calls reach the pinned handler. `WHN_DROP` counts the rejected call;
`WHN_RESTORED` and `WHN_SEND` count the forwarded call. No server restart,
membership churn or other Matching operation is injected.

On the same run and control queue, complete task 3 after the rejection and
poll task 7 with capability enabled. Require a distinct token, a ready control
poll and no replay or forwarded call for 2.5s before the new signal. Then
require an accepted notification with task 7's exact token and execution.
Check one drop and one forwarded call through completion, two persisted
signals at events 5 and 9, linked task completions 4/8/12, close 13 and no
category-7 inserts. This bounds the no-replay claim to the observation window.

## Remaining delivery scope beyond metrics

Source review of deacedc6 against Go 6f1263af. No new runtime failure is
established. The following differences are narrower than missing event types:

- **Rollout timing.** Go checks before building a snapshot and again at send
  (`workflow_heartbeat_notification.go:145,236`). Update preparation also
  snapshots under the lease, then sends on success before the long poll
  (`api/updateworkflow/api.go:155,196,532`). Rust records a release flag in
  `engine/updates.rs` and builds/checks once in `services/history/heartbeat.rs`.
  A live flag change between preparation and send can change eligibility;
  the static 0/100 controls cannot establish this race. Both use namespace,
  NUL, workflow ID as the rollout key. Intermediate percentages remain unpaired.
- **Eager task path.** Go `api/create_workflow_util.go:119` uses the eager
  capability and control queue. Rust `engine/start.rs:177` declines optional
  eager execution. A fallback ordinary poll is not evidence of eager delivery.
- **Detached context.** Go uses `context.WithoutCancel` plus a fresh deadline
  and panic capture. Rust spawns a Tokio task with local and RPC deadlines;
  its sender does not explicitly propagate caller metadata. Check actual
  Matching ingress headers before inferring an interoperability difference.

Prioritize a capable outstanding task with Update A, duplicate A, Update B
and a later signal, then reverse signal/Update order. Check exactly one
notification before completion, the same started token, no second send,
correct acknowledged Update outcomes and no outbound task. Include existing-run
Update-with-Start (`engine/updates/multi.rs:190`); a newly created run need
not have a started task. This tests the registry path rather than just the
buffered-event predicate. No such result is claimed by the signal suite.

Next compare delivery after timeout on a different worker (queue replacement
and capability removal), transient and clean speculative starts, inline token
reconstruction and cache reload. Pinned Go `workflow_heartbeat_notification_token_test.go`
and `workflow_heartbeat_notification_worker_control_queue_test.go:122` cover
these distinctions. Rust `has_started_workflow_task` already checks both
scheduled and started IDs (`workflow_task.rs:224`); absence of duplicate
checks inside token encoding alone is not a proven bug. Other unpaired cases
include external signal/cancel outcomes, child start behind an outstanding
task, failure/cancel/timeout outcomes, Nexus inputs and actual host churn.
