# Closed snapshots with a pending activity

## Recurring cron with run-local heartbeats

Dispatch `history-state-backfill.yml` with `cancellation=activity-cron`.
Each three-run chain begins with a successful result. The middle run
fails (`activity-cron-mixed`) or times out (`activity-cron-result-timeout`);
worker cancellation ends the final workflow. The next cron start carries
the last successful result and the intervening failure or start-to-close
timeout, but the activity poll has no inherited heartbeat. Activity ID and
schedule event 5 repeat; the start request UUID and heartbeat are run-local.

Task-driven closes use event 9 after a second workflow task. The timeout
uses event 6 without another task. Validate cron successor links, prior
results and failure details when either neighbor arrives. This scope is
one transiently started activity with heartbeat on non-child cron runs
without workflow retry policies, activity cancellation or mixed operations.

[Focused run 52895647509](https://github.com/auenkr/temporal-rs/actions/runs/52895647509)
at `79c2d719f` passed 26 Rust tests and all eight case/peer jobs. Each
job exercised all six delivery permutations (18 runs), including duplicate
and stale snapshots. Only the terminal run became current; exact history,
branch and full activity rows survived replay with one fetch per run.
Rust rejected every cross-run heartbeat substitution. Standby insert
triggers saw no activity dispatch, retry timer or activity timeout.

## Pending activity across workflow retries

Dispatch `history-state-backfill.yml` with `cancellation=activity-retries`.
Both cases reuse the activity ID and schedule event 5 across workflow
attempts. Each poll starts activity attempt one without inherited details;
the worker heartbeats its run ID. Workflow failure belongs to the next
workflow start, not the new activity's retry failure field.

- `activity-retry`: a second workflow task fails or completes the run at
  event 9. Both two-run orders and all six three-run permutations exercise
  the linked application failure and completed owner (22 runs per pair).
- `activity-timeout`: no second task. Run timeout at event 6 links to a
  retry, then the second run exhausts its policy. Both orders cover four
  runs per pair. Require the execution deadline to remain in the future.

[Focused run 52894380902](https://github.com/auenkr/temporal-rs/actions/runs/52894380902)
at `f6b58351f` passed 26 Rust tests and all eight case/peer jobs. Go and
Rust preserved each run's complete activity row, distinct request UUID,
heartbeat, workflow retry metadata, branch and owner on duplicate and stale
delivery. Rust receivers rejected all ten cross-run heartbeat substitutions
per sender. Standby insert triggers found no activity dispatch, retry timer
or timeout. Scope is finite workflow retry policies, one transient started
activity with heartbeat, no child, cron, cancellation or other pending work.

## Continue-As-New with run-local progress

Dispatch `history-state-backfill.yml` with `cancellation=activity-chain`.
Each run uses the workflow ID as its activity ID and schedules at event 5
in batch 4. The worker sees no inherited heartbeat, then heartbeats the
run ID. A second workflow task (6–8) continues as new or completes at 9.
Both senders retain distinct start request UUIDs and heartbeat details in
each closed run. Activity and schedule IDs alone cannot identify progress.

Rust checks the closing task and successor ID against history, requires
workflow initiation on successors and keeps existing predecessor and
current-owner checks. Only the completed tail becomes current. This path
requires one transiently started activity with heartbeat, no cancellation,
and no workflow retries, cron, child, fork or mixed operations.

[Focused run 52893050520](https://github.com/auenkr/temporal-rs/actions/runs/52893050520)
at `2285d0713` passed 26 Rust tests and all four peer pairs. Each pair ran
both two-run orders and all six three-run permutations (22 distinct runs).
Duplicate and stale deliveries preserved ownership, exact history, branch
and full per-run ActivityInfo with one fetch per run. Each Rust receiver
rejected all eight substitutions of a successor heartbeat on predecessor
replay. Standby insert triggers saw no activity transfer, retry or timeout.

## Cancellation requested in the closing task

Dispatch `history-state-backfill.yml` with `cancellation=activity-cancel`.
The first workflow task schedules activity 5 and forces another task (6).
After a transient start and heartbeat, the second task starts at 7 and
completes at 8. Its commands request cancellation at 9 and complete the
workflow at 10. The activity has not acknowledged cancellation.

Pinned Go `ApplyActivityTaskCancelRequestedEvent` sets `CancelRequested`
and uses the request event ID, not the schedule or task completion ID,
as `CancelRequestId`. Both senders preserved heartbeat progress and timer
mask 3. Rust validates both event links and applies the request from history
before comparing the entire pending map. Comparing at schedule time would
reject the later cancellation; copying flags would bypass history evidence.

[Focused run 52891808591](https://github.com/auenkr/temporal-rs/actions/runs/52891808591)
at `bc3bbeb7a` passed 26 Rust tests and all four Go/Rust peer pairs.
Two deliveries preserved the full activity row, owner, branch and history
with one fetch. No standby activity transfer, retry timer or timeout was
inserted. Rust rejected a missing flag, wrong request ID and replay that
removed cancellation. This case requires one started, heartbeating activity
and a completed standalone workflow; it does not cover acknowledged
cancellation, queued cancellation or mixed cancellation batches.

## Mixed activities at termination

Dispatch `history-state-backfill.yml` with `cancellation=activity-mixed`.
One workflow task schedules three activities on separate queues in batch 4.
Both Go and Rust retained the following rows when termination arrived in
its own batch at event 8:

- 5: failed after heartbeat, waiting for attempt two, timer mask 4.
- 6: transient first start with a distinct heartbeat, timer mask 1.
- 7: unstarted without heartbeat or failure, timer mask 0.

Do not assume each started activity carries the standalone timer mask.
Validate the contiguous schedule IDs, unique activity IDs, count and
batch links; reconstruct each row against its own schedule. Compare all
pending rows on replay, not just the first. This extends the earlier
single-row cases only for termination after one schedule batch; it does
not add running recovery, multiple workflow tasks, activity terminal
events, sessions, linked runs or mixed pending operation types.

[Focused run 52890136238](https://github.com/auenkr/temporal-rs/actions/runs/52890136238)
at `fa5270a68` passed 26 Rust tests and all four Go/Rust peer pairs.
Two deliveries preserved every ActivityInfo protobuf, ownership, branch
and exact history with one fetch. Standby insert triggers found no activity
dispatch, timeout or retry timer. Rust rejected missing rows, duplicate IDs,
heartbeat data on the queued activity and changed progress on row 6 at replay.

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
multiple pending activities at same-task completion, prior retries, sessions, workflow build ID
routing, children, cron, linked runs or mixed pending operations.
