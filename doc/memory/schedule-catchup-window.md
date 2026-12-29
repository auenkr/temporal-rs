# Schedule catch-up windows

The two Go schedulers resolve a persisted catch-up window differently, at Go
pin 6f1263af4. Never share one rule between them.

| Persisted window | V1 `getCatchupWindow` (`service/worker/scheduler/workflow.go`) | CHASM `catchupWindow` (`chasm/lib/scheduler/spec_processor.go`) |
| --- | --- | --- |
| unset | default, 365 days | default, 365 days |
| zero or negative | minimum, 10 seconds | default, 365 days |
| positive, below the minimum | 10 seconds | 10 seconds |
| other | as stored, with nanoseconds | as stored, with nanoseconds |

Both work on `AsDuration`, which saturates and accepts mixed signs. Resolve the
whole duration, never the seconds and nanoseconds apart. The stored message
stays as it is; only the Describe reply contains the resolved value.

The CHASM default and minimum come from the dynamic setting
`scheduler.tweakables` (`DefaultCatchupWindow`, `MinCatchupWindow`), per
namespace and on every use. The default is used as it is, even below the
minimum. V1 does not read this setting; its values are constants in Go.

In Rust, History resolves the setting for each transaction (`Settings` in
`mutable_state/mod.rs`) and passes it through `NodeBackend` to the scheduler
context. The settings closure finds the namespace name in the registry cache
only. A miss would silently select the global value, so the scheduler timer
loads the namespace first.

A configured window can be fractional, zero or negative, unlike a dispatched
stored one. Go misses an action if `now - time > window`, for due actions only.
Compute `now - window` in nanoseconds and round up to a whole second, but never
beyond the due actions. Do not truncate the window to seconds.

## Divergence fixed in the CHASM Describe

Rust took the seconds only and wrote them over the stored seconds, so the
stored nanoseconds stayed in the reply. By that code 0.5s was described as 365
days and 0.5s, 9.5s as 10.5s and -0.5s as 365 days less 0.5s. Go replies 10s,
10s and 365 days. An update of a paused schedule can store such windows.
`active::catchup_window` now follows Go for Describe and for the generator.

`active::period` still refuses windows with nanoseconds or below zero, so no
schedule with one is dispatched by Rust. That guard is unchanged.

## When a buffered start expires

Go's `startWorkflowDeadline` (`chasm/lib/scheduler/invoker_tasks.go`) is the
actual time plus the larger of the resolved catch-up window and 5 seconds. A
start is late if the time is strictly after that. A manual start is never late.

Only `ProcessBuffer` checks it, when it readies a start with attempt 0, or with
attempt -1 under BUFFER_ONE. A late start is dropped before it takes a limited
action, and `missed_catchup_window` grows only if the schedule could still act
(not paused, not exhausted). `Execute` never checks it. The Go comment that the
deadline bounds retries is misleading: a start with attempt 1 or more is
limited by 10 attempts, not by time.

Go runs the generator and `ProcessBuffer` in one transaction, so an action that
the generator kept cannot be late there. The deadline matters only for starts
that wait for an earlier one (the BUFFER policies), and for attempt 0 starts
that a migration brings.

Rust has no expiry, on purpose. Its generator stores attempt 1 directly, and
the guards refuse every start that could expire in Go. Do not add a check to
the dispatch: after an outage Go still runs a ready start whose window has
passed. Port the rule above to a `ProcessBuffer` before a guard admits BUFFER
policies or attempt 0 starts.

## Comparisons

* `evals/chasm/scheduler_invoker_test.go.txt` records 17 raw windows with three
  overlap policies (unspecified, ALLOW_ALL and the unknown 999) under five
  pairs of configured default and minimum, and what Go's
  `Scheduler.Describe` replies. The Rust test in `listing.rs` stores each
  through the update operation, reloads the tree and compares the reply and the
  stored policies. chasm.yml runs both.
* The same file records Go's `ProcessTimeRange` for five windows, the five
  pairs and 164 times: missed actions, and the first start or next wakeup. The
  test in `active.rs` compares the generator, 4,100 rows.
* `scheduler_update_times` stores 9.5s and requires 10s from Describe, and 365
  days for an unset window. `scheduler_update_handoff` does the same with
  `config/scheduler-update.yaml`, which requires 11.5s and 2h. There the other
  History owner replies.
* `scheduler_catchup` creates a schedule without a window. The 12s default in
  `config/scheduler-catchup.yaml` decides that one boundary is missed during
  the outage. With the built-in default none would be.

* The same file runs Go's `ProcessBuffer` on starts with attempt 0, 1 and 2
  around each deadline, 2,025 rows. The test in `active.rs` reloads the same
  start. With attempt 1 it must give its request at any age. With attempt 0
  Rust must refuse it, and Go must drop it exactly by the rule above.
  `recordCatchup` also requires that `ProcessBuffer` keeps all that
  `ProcessTimeRange` just made.
* `scheduler_once_late`, part of the untraced `scheduler_once`, stops Frontend
  before a boundary and starts it 12 seconds after it, with a window of 10
  seconds. The start must be pending meanwhile, run later and not count as
  missed.

Dispatch `scheduler_*` evals of one commit from separate branches. They share a
concurrency group per branch, and the later one cancels the earlier one.

By reading only, V1 in `temporal-worker` agrees with its column above, and so
does the isolated handler in `reservation/schedule.rs`.

## Evidence

| Commit | Actions run | Result |
| --- | --- | --- |
| 5b290c0cd | [52581933156](https://github.com/auenkr/temporal-rs/actions/runs/52581933156) | 44,816 V1 overlap rows, worker SDK and Matching jobs passed |
| 47b5802b0 | [52585190455](https://github.com/auenkr/temporal-rs/actions/runs/52585190455) | 51 CHASM policies match Go's Describe after a reload |
| 47b5802b0 | [52585198511](https://github.com/auenkr/temporal-rs/actions/runs/52585198511) | 9.5s stored by Go is described as 10s by Rust, and the reverse; one iteration on PostgreSQL |
| 2ef516a7c | [52589093039](https://github.com/auenkr/temporal-rs/actions/runs/52589093039) | 255 described policies and 4,100 generator rows match Go under five pairs of settings |
| 2ef516a7c | [52589200830](https://github.com/auenkr/temporal-rs/actions/runs/52589200830) | Go and Rust History describe 9.5s as 11.5s and an unset window as 2h, across swaps in both directions; one iteration on PostgreSQL |
| 2ef516a7c | [52589104057](https://github.com/auenkr/temporal-rs/actions/runs/52589104057) | Configured 12s default: one boundary missed and one recovered after the outage, on Go and on Rust; one iteration on PostgreSQL |
| a42a0dee6 | [52593527165](https://github.com/auenkr/temporal-rs/actions/runs/52593527165) | 2,025 `ProcessBuffer` rows: Rust keeps each start that Go keeps with attempt 1, and refuses attempt 0 |
| a42a0dee6 | [52593533888](https://github.com/auenkr/temporal-rs/actions/runs/52593533888) | A start with a 10s window ran 14 to 31 seconds late and was not missed, on Go and in all seven Rust swaps; one iteration each on PostgreSQL |

The update handoff runs also checked formatting, one start after activation and no second
start after the next boundary, in both directions.

## Limits

Only the two catch-up fields of `scheduler.tweakables` are ported. Other fields
have no effect on Rust CHASM. The generator is not compared for stored
fractional windows, because the guard keeps them out. The live configurations are global: selection by namespace
relies on the shared settings code and was not run live, nor was a change of
the setting while the servers run.

The deadline of BUFFER_ONE starts with attempt -1 and of manual starts was read,
not compared. Rust refuses a start that Go has already retried (attempt 2 or
more), so one in backoff is not dispatched after a handover to Rust. Rust
retries through the transfer queue, without Go's attempt count, backoff fields
and limit of 10.

The live check calls the scheduler service directly. No V1 workflow with a
stored fractional, zero or negative window was run or replayed. Also untested:
a negative stored `remaining_actions` in V1, where Go's preview by reading would
panic on a negative slice capacity and Rust returns no times.
