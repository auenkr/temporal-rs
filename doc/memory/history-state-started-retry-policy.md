# Started task timeouts at retry policy boundaries

Dispatch `history-state-backfill.yml` with `started_retry_policy=true`.
The Go source polls and holds the task. Apply the task timeout after
configuring each run timeout so the task timer cannot fire first.
The source must show a force-close failure referencing schedule 2 and
start 3 followed by the workflow timeout at 5.

At Go pin `6f1263af4e13f70502187053004d4680d582e043`,
`common/retrypolicy/retry_policy.go` tests literal membership of
`TemporalTimeout:StartToClose`. `service/history/workflow/retry.go`
does this before checking attempts or calculating the delay.
The listed fixture checks NON_RETRYABLE_FAILURE on a one-attempt
root and on continued runs with an attempt remaining. The control
keeps `TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE` and unrelated
entries. It retries until the next capped delay crosses the deadline.

The two cutoff fixtures start from a root or Continue-As-New. Rust
requires the actual close before the execution deadline and a positive
capped delay that would place the retry strictly after it. The terminal
TIMEOUT has no successor. Recovery still checks task references, start
identity, retry ancestry, policy and timestamps before storing history.
Cron handling is unchanged.

[Actions run 52830210234](https://github.com/auenkr/temporal-rs/actions/runs/52830210234)
on `b05da6cd0` passed formatting, 17 Rust tests and eight paired jobs.
Each receiver verified 35 delivery orders and 91 run histories. Duplicate
delivery preserved branches without another fetch. Stale snapshots
returned Aborted and left storage and the current owner unchanged.

## Execution expiry takes precedence

At the same Go pin, `service/history/timer_queue_active_task_executor.go`
initializes the run timer's retry state to TIMEOUT and evaluates retry
only while the execution deadline is absent, zero or strictly ahead.
The execution timer calls `TimeoutWorkflow` directly with TIMEOUT and
an empty successor ID. Both paths skip the exact type match at expiry.

Dispatch `listed_expiry=true` to compare started and unpolled tasks
at the five-second execution deadline against a started task timing
out earlier. All cases include `TemporalTimeout:StartToClose`. The
singleton root allows one attempt and the final Continue-As-New run
allows two. Only the earlier timeout reports NON_RETRYABLE_FAILURE.

Rust accepts the five-event expiry through the same deadline validator
as the unpolled case. The run and execution deadlines must agree and
the close must be at or after expiry. An exact match still requires
attempt one, no successor and matching persisted types. An outstanding
task must have a matching force-close failure before the timeout.

[Actions run 52832027195](https://github.com/auenkr/temporal-rs/actions/runs/52832027195)
on `c5d0240e5` passed formatting, 17 Rust tests and all six paired jobs.
Each receiver verified 27 orders covering 69 run histories. Duplicate
delivery preserved branches without refetching. Each stale replay
returned Aborted and preserved storage and current ownership.
