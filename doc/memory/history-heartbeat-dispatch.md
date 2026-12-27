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
1cb2db6f with unchanged comparison assertions. Candidate result pending.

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

## Failed-write regression (prepared, not run)

`t3/history-heartbeat-write-regression` builds on 06888350 without changing
production code. `heartbeat_failed_write_rolls_back_before_retry` uses the
shard fake store's one-shot update conflict before mutation application. It
requires one rollback, zero notifications and no buffered row, then a fresh
lease at the original record version. Repeating the same signal ID must
advance the version once, persist one buffered batch and notify exactly once
before release, with no additional callback at release. This exercises the
cache hook, not Matching delivery or an ambiguous post-commit timeout. The
heartbeat Actions selector checks the named test and captures `rollback.trace`.
