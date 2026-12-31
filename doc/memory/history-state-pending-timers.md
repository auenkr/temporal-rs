# Closed snapshots with pending workflow timers

Dispatch `history-state-backfill.yml` with `cancellation=timer-pending`.
The first workflow task completes at 4 and starts `later` at 5 (60 seconds)
and `earlier` at 6 (30 seconds). The close is 7. Both senders retain both
TimerInfo rows, but the close batch matters:

- `timer-completed`: the worker completes in that same batch. Neither timer
  received a task before closure.
- `timer-terminated`: termination follows in a separate batch. Only event 6
  carries task status 1. Deadline order, not event order, selects the timer.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` derives expiry from
event time plus start-to-fire timeout in `ApplyTimerStartedEvent` and skips
closed workflows in `refreshTasksForTimer`. Rust closed replay derives the
rows from history and reconstructs the prior task marker for termination
using normal deadline ordering and the run expiration cutoff. It compares
the whole map before publishing and never enqueues a user timer. Ordinary
event replay still creates the next task.

[Focused run 52896972376](https://github.com/auenkr/temporal-rs/actions/runs/52896972376)
at `cae693b7d` passed 26 Rust tests and all eight case/peer jobs. Two
deliveries preserved exact rows, history, branch and current ownership
with one successful fetch. Standby PostgreSQL insert triggers observed no
user timer, activity timer or activity dispatch. Rust rejected missing rows,
bad event links, changed expiry, wrong task status and mismatched timer IDs
before publication, and rejected changed expiry on duplicate replay.

## One fire followed by cancellation and completion

Dispatch `history-state-backfill.yml` with `cancellation=timer-mixed`.
Pinned Go's `ApplyTimerStartedEvent` increments the cumulative count;
`ApplyTimerFiredEvent` and `ApplyTimerCanceledEvent` remove pending rows
without decrementing it. Four starts (5–8), a fire (9 → 8), and cancellation
(13 → 7) leave count 4 and only rows 5 and 6. The second workflow task
completes at 12 and closes the workflow at 14 in the cancellation batch.

- `timer-mixed-armed`: canceling the next deadline removes its task marker.
  Neither survivor is armed because the workflow closes in the same batch.
- `timer-mixed-later`: canceling a later deadline leaves row 6 marked.

Rust checks unique starts, the earliest eligible fire, both timer ID/start
links and the second task chain. It reconstructs the marker after the fire
without creating a standby task and compares the entire surviving map.
[Focused run 52898648690](https://github.com/auenkr/temporal-rs/actions/runs/52898648690)
at `524c573dc` passed 26 Rust tests and both cases across all four Go/Rust
sender/receiver pairs. Duplicate delivery preserved history, ownership and
rows with one fetch. Rust rejected substituting ended rows before publication
and adding them back on replay. All eight standby audits saw zero user timer,
activity timer or activity transfer inserts.

## Reused IDs across Continue-As-New and finite retries

Dispatch `history-state-backfill.yml` with `cancellation=timer-chains`.
`timer-chain` continues as new and `timer-retry` fails with retry in progress;
both end in a completed run. Each run starts the same timer ID (workflow ID)
at event 5, schedules another workflow task at 6 and closes at 9. Pinned Go
retains one row per run with task status 1, not a shared timer. The timeout
increases by one second per run, so substituting a sibling row changes expiry
even though the ID and start event number match. Rust reconstructs the marker
at workflow task scheduling without enqueueing work and validates the entire
row against that run's history. Existing successor and retry checks apply.

[Focused run 52899791569](https://github.com/auenkr/temporal-rs/actions/runs/52899791569)
at `5eddb54b4` passed 26 Rust tests and eight paired jobs. Each pairing tested
both two-run orders and all six three-run orders per case, with 22 history
fetches per case. Duplicate and stale delivery preserved the terminal owner,
history and isolated rows. Rust rejected replay with the next run's timer.
All eight audits observed zero standby user timer, activity timer or activity
transfer inserts.

## Timeout retries and recurring cron

Dispatch `history-state-backfill.yml` with `cancellation=timer-recurring`.
Pinned Go's `workflow/timer_sequence.go` skips task creation when the first
timer is due after run expiration. The TimerInfo row still exists. Each run
reuses the workflow ID as timer ID and event 5 as the start, with a distinct
30–32 second delay. Rebuild the marker using the run's own expiration, not
the successor's deadline or the presence of a pending row.

- `timer-timeout`: both runs time out at event 6 without a second task.
  The first retries and the second exhausts the finite policy. Both orders
  preserve task status 0 because the run timeout is four seconds.
- `timer-cron-mixed`: success, failure, then cancellation. Each run closes
  at event 9 with its timer armed (status 1).
- `timer-cron-result-timeout`: success, timeout, then cancellation. The
  two-second run timeout suppresses the marker on **all three** runs, not
  just the one that times out at event 6. Both cron cases exercise all six
  delivery orders and preserve the prior result across the middle run.

[Focused run 52901010792](https://github.com/auenkr/temporal-rs/actions/runs/52901010792)
at `66540b356` passed 26 Rust tests and all 12 paired jobs. Duplicate and
stale deliveries preserved the terminal owner, history and per-run rows.
Rust rejected cross-run timer substitutions. All standby audits observed
zero user timer, activity timer or activity transfer inserts.

## Cron with a finite retry policy

Dispatch `history-state-backfill.yml` with `cancellation=timer-policy`.
Pinned Go evaluates retry before cron. In `timer-cron-policy-failure` and
`timer-cron-policy-timeout`, attempt one closes IN_PROGRESS. Attempt two
closes MAXIMUM_ATTEMPTS_REACHED but still links to a cron successor at
attempt one. `timer-cron-policy-success` goes straight to cron. Rust keeps
the actual close classification until it can compare it with the retry
policy and failure, rather than treating every pending timer as a generic
close. The final canceled run owns the workflow ID.

[Focused run 52902421489](https://github.com/auenkr/temporal-rs/actions/runs/52902421489)
at `f3a595994` passed 26 Rust tests and 12 paired jobs. Each pairing covered
both two-run orders for success and all six three-run orders for each case.
Replays retained the policy, attempts, history, owner and distinct expiries
under a reused timer ID. The timeout case retained unarmed rows; success and
failure retained armed rows. Rust rejected cross-run row substitutions.
No audit observed standby user timer, activity timer or activity transfer
inserts.

## Unlimited cron retries and non-retryable type lists

Dispatch `history-state-backfill.yml` with `cancellation=timer-extended`.
Pinned Go checks retryability before exhaustion. A zero maximum with a
policy means unlimited retries, not a missing policy. The unlimited failure
and timeout fixtures explicitly cancel attempts two through four under a
one-minute execution deadline. Success or a listed failure after a retry
instead resumes cron at attempt one. No fixture waits for exhaustion of
an unlimited policy.

With a finite two-attempt policy, `CronFailure` and
`TemporalTimeout:StartToClose` skip retry and retain a cron successor.
The matching application failure also wins on the last allowed attempt.
The controls `cronfailure`, `TemporalTimeout:Heartbeat` and
`TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE` permit retry and exhaustion.
Compare the complete ordered type list, backoff, intervals and attempt
against each run's start event, not just the original policy.

[Focused run 52903643016](https://github.com/auenkr/temporal-rs/actions/runs/52903643016)
at `04f57ae7e` passed 26 Rust tests and eight cases across all four peer
pairs. Duplicate and stale deliveries preserved ownership, history and
run-specific timer rows. Rust rejected cross-run substitutions. All 32
standby audits saw zero user timer, activity timer or activity transfer
inserts.

Linked support requires one pending timer. Combined policies permit zero
or limits above one; negative limits and limit one remain guarded here.
Children, running workflows, linked mixed operations and linked fire/cancel
sequences remain outside this path.

## Standalone close with activities and timers

Dispatch `history-state-backfill.yml` with `cancellation=work-mixed`.
Go and Rust allow the same string as an activity ID and a timer ID.
Validate uniqueness within each map, not across them. The activity map is
keyed by schedule event ID, not ordinal: timer starts consume event IDs too.

- `work-completed`: activity 5 and timers 6 and 7 share the completion
  batch. Neither user timer is armed and the activity has no progress.
- `work-terminated`: activity 5 waits for retry, 6 has started and
  heartbeated, and 8 is queued. Timer 7 is due later than 9, so only 9
  retains its task marker. Termination is event 10. The verifier counts
  each schedule kind separately before comparing persisted counters.

[Focused run 52906179743](https://github.com/auenkr/temporal-rs/actions/runs/52906179743)
at `3ff0bc864` passed 26 Rust tests and both cases across all four peer
pairs. Duplicate delivery preserved both complete maps, history and owner
with one successful fetch. Rust rejected cross-kind event links before
publication and independent mutations of either map on replay. All eight
audits saw no standby activity transfers, activity timers or user timers.
This mixed path excludes linked runs, cron, workflow retries, children,
signals, cancellation and fired or canceled timers.

## Completion with an outgoing signal, activity and timer

Dispatch `history-state-backfill.yml` with `cancellation=signal-work`.
Only standalone completion is supported here: task completion 4, outgoing
initiation 5, one activity and one timer in either order at 6 and 7, then
close 8. The activity and timer reuse the same string ID. The signal must
target a distinct run in the same namespace. Preserve the original nonzero
SignalInfo request UUID from storage; the initiation event cannot supply it.
Linked runs, children, cron, workflow retries and other close shapes remain
guarded for this combination.

Keep the separately acknowledged control on isolated shard one as well.
[Run 52907312639](https://github.com/auenkr/temporal-rs/actions/runs/52907312639)
caught native replication of that random-ID control in six jobs. Pinning it
keeps the standby transfer audit unfiltered. Only the control delivers a
signal to the active destination; sender replay must not publish the target.

[Run 52908124415](https://github.com/auenkr/temporal-rs/actions/runs/52908124415)
at `4492cbce8` passed 26 Rust tests and eight comparisons across all four
Go/Rust peer pairs. Two deliveries preserved the owner, history and all three
maps with one fetch. Rust rejected missing or malformed signal evidence,
overlapping activity links and independent replay mutations. All eight audits
saw no standby signal or activity transfers, activity timers or user timers.
