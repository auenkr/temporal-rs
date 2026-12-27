# Workflow heartbeat notification delivery probe (not run)

`t3/history-heartbeat-dispatch-probe` builds on the ordinary-start capability
candidate 57a01519, not the cancellation branch. No dispatch implementation
change or pass claimed. The preparation branch is not a push trigger. After
approval, a single push to `t3/history-heartbeat-dispatch-run` runs the pair;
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
attempt on that task. Rust registers both namespace keys but has no equivalent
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
