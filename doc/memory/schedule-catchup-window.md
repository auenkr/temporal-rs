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

## Divergence fixed in the CHASM Describe

Rust took the seconds only and wrote them over the stored seconds, so the
stored nanoseconds stayed in the reply. By that code 0.5s was described as 365
days and 0.5s, 9.5s as 10.5s and -0.5s as 365 days less 0.5s. Go replies 10s,
10s and 365 days. An update of a paused schedule can store such windows.
`active::catchup_window` now follows Go for Describe and for the generator.

`active::period` still refuses windows with nanoseconds or below zero, so no
schedule with one is dispatched by Rust. That guard is unchanged.

## Comparisons

* `evals/chasm/scheduler_invoker_test.go.txt` records 17 raw windows with three
  overlap policies (unspecified, ALLOW_ALL and the unknown 999) and what Go's
  `Scheduler.Describe` replies. The Rust test in `listing.rs` stores each
  through the update operation, reloads the tree and compares the reply and the
  stored policies. chasm.yml runs both.
* `scheduler_update_times` and `scheduler_update_handoff` store 9.5s and
  require 10s from Describe. In the handoff the other History owner replies.

By reading only, V1 in `temporal-worker` agrees with its column above, and so
does the isolated handler in `reservation/schedule.rs`.

## Evidence

| Commit | Actions run | Result |
| --- | --- | --- |
| 5b290c0cd | [52581933156](https://github.com/auenkr/temporal-rs/actions/runs/52581933156) | 44,816 V1 overlap rows, worker SDK and Matching jobs passed |
| 47b5802b0 | [52585190455](https://github.com/auenkr/temporal-rs/actions/runs/52585190455) | 51 CHASM policies match Go's Describe after a reload |
| 47b5802b0 | [52585198511](https://github.com/auenkr/temporal-rs/actions/runs/52585198511) | 9.5s stored by Go is described as 10s by Rust, and the reverse; one iteration on PostgreSQL |

The live run also checked formatting, one start after activation and no second
start after the next boundary, in both directions.

## Limits

The tests use the default tweakables; Rust CHASM does not read the dynamic
settings for the default and the minimum. The generator is not compared for
fractional windows, because the guard keeps them out.

The live check calls the scheduler service directly. No V1 workflow with a
stored fractional, zero or negative window was run or replayed. Also untested:
a negative stored `remaining_actions` in V1, where Go's preview by reading would
panic on a negative slice capacity and Rust returns no times.
