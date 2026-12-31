# Closed snapshots with a pending activity

## Termination during retry backoff

Dispatch `history-state-backfill.yml` with `cancellation=activity-backoff`.
The worker heartbeats and fails attempt one with a retryable application
failure. The client terminates before attempt two's 15-second delay expires.
History still has only six events, so distinguish backoff from a transient
start using the durable ActivityInfo, not the event count.

Pinned Go `ClearActivityStartedState` and `UpdateActivityInfoForRetries`
in `go/service/history/workflow/activity.go` clear start ID, version, time,
clock, request ID and per-attempt timers. Both senders retained timer bit 4
(schedule-to-close), the prior worker identity, heartbeat, failure and
completion time. Require heartbeat before or at failure completion, then
close strictly before the next schedule. Keep the finite policy, ancestry,
single-activity and schedule checks. This does not cover an overdue retry,
missing heartbeat, timeout failure or a running workflow.

[Focused run 52888393658](https://github.com/auenkr/temporal-rs/actions/runs/52888393658)
at `6f3e38a5b` passed 26 Rust tests and all four sender/receiver pairs.
Replay preserved the complete activity row, history, branch and owner with
one fetch. Standby insert triggers saw no activity transfer, retry timer or
timeout. Rust rejected stale request IDs, per-attempt timer bits, missing
failure and a future heartbeat before publication.

## Termination after a transient start

Dispatch `history-state-backfill.yml` with `cancellation=activity-started`.
The first task completes and schedules activity 5 in batch 4. The worker
polls and heartbeats, optionally fails once with a retryable application
failure, polls again (checking heartbeat carryover), and heartbeats with
new details. Client termination is a separate batch at event 6. Neither
the transient start (-124) nor the intermediate failure appears in history.

Pinned Go `MutableStateImpl.UpdateActivityProgress` writes the heartbeat
identity to `RetryLastWorkerIdentity` even on attempt one. A failed attempt
also leaves `LastAttemptCompleteTime` before the next scheduled time.
The first comparison (52886206467) exposed both assumptions and a verifier
that only allowed shorter termination histories. Preserve the full row,
including start clock, request UUID, timer bits, failure and heartbeat;
do not use the timer bits as instructions to recreate activity work.

[Focused run 52887341849](https://github.com/auenkr/temporal-rs/actions/runs/52887341849)
at `4380c225f` passed 26 Rust tests and both cases across all four peer
pairs. Two deliveries used one history fetch and preserved exact history,
branch, current ownership and protobuf-equal ActivityInfo. Standby insert
triggers observed no activity transfer, retry timer or timeout. Rust also
rejected a heartbeat predating start, malformed schedule/attempt evidence
and changed replay identity. Scope: one standalone terminated workflow,
finite activity retry policy, heartbeat on the current attempt, and only
retryable application failures for prior attempts. No running recovery,
linked runs, sessions, build routing or mixed pending operations.

## Completion before dispatch

Dispatch `history-state-backfill.yml` with `cancellation=activity-pending`.
The worker schedules one activity and completes the workflow in the same
response. Completion of the workflow task is event 4, the activity schedule
is 5, and workflow completion is 6. Both senders retain ActivityInfo keyed
by 5 in batch 4, attempt one, no start and no timer status. The activity
has a three-attempt retry policy; the workflow has none.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` builds ActivityInfo
from the schedule in `go/service/history/workflow/mutable_state_impl.go`
(`ApplyActivityTaskScheduledEvent`). `refreshTasksForActivity` in
`go/service/history/workflow/task_refresher.go` skips non-running workflows.
Rust ordinary event replay generates an activity transfer and then an
activity timer. Closed snapshot recovery instead reconstructs the pending
row from the schedule, compares the complete protobuf with the snapshot
before publication and skips both kinds of work. Ordinary replay is unchanged.

[Focused run 52884868895](https://github.com/auenkr/temporal-rs/actions/runs/52884868895)
at `706dbe593` passed 26 Rust tests and all four Go/Rust sender/receiver
pairs. Two deliveries preserved current ownership, exact history, branch
and full activity state with one successful fetch. PostgreSQL insert
triggers saw no standby activity dispatch, retry timer or timeout task.
Rust rejected a wrong batch, started ID, changed attempt, extra row and
wrong queue without publishing the run. A changed activity ID on replay
was rejected and the original snapshot still replayed successfully.

This is not support for running workflows, previously started activities,
multiple pending activities, prior retries, sessions, workflow build ID
routing, children, cron, linked runs or mixed pending operations.
