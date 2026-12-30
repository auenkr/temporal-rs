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
Simultaneous execution expiry and an exact listed type remain excluded
for started tasks. Cron handling is unchanged.

[Actions run 52830210234](https://github.com/auenkr/temporal-rs/actions/runs/52830210234)
on `b05da6cd0` passed formatting, 17 Rust tests and eight paired jobs.
Each receiver verified 35 delivery orders and 91 run histories. Duplicate
delivery preserved branches without another fetch. Stale snapshots
returned Aborted and left storage and the current owner unchanged.
