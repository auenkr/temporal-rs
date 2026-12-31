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

Scope: standalone completion or termination after one timer-start batch.
Running workflows, fired or canceled timers, linked runs, cron, children,
workflow retries and mixed pending operations remain outside this path.
