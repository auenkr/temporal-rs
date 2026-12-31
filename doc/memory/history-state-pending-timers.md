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

Scope remains standalone closed runs. Other fire/cancel sequences, running
workflows, linked runs, cron, children, workflow retries and mixed pending
operations remain outside this path.
