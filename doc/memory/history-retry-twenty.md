# Single-revision standalone retry comparison

The isolated caller runs 8 failure jobs (two owners × two replacement owners
× cancel/exhaust) and 4 each for timeout same-owner, timeout takeover and
insufficient budget (two initial owners × Heartbeat/StartToClose). The last
three groups use neutral failure axes. Each job has disposable PostgreSQL.

Base `cbb714a9` already combines `d008686d6` timeout support and the Rust-only
`072527c07` cancellation delta. Do not reapply those dependencies. The failure
fixture matches `8ecf3545c`, the budget fixture matches `7db68baa4`. Keep the
Go pin, Rust gates, marker checks and all persisted-state and late poll checks.
Separate timeout cancellation and pre-expiry budget takeover are not counted.

Actions `52182771451` passed **20/20** at the single revision
`1127708ba578a8a570abf23b047d31deaef2af23`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Reported groups: failure 8/8,
timeout 4/4, takeover 4/4, budget 4/4. This resolves the split-revision
evidence gap for this candidate, not for a later integration tree. Budget
checks retain the positive size-estimate exception only with unchanged other
fields, outcome and execution/CHASM columns. Quiet polls are bounded.

## M2 integration order

1. On the existing scheduled-dispatch stack, port missing hunks only from
   `git diff c05b27011 cbb714a9 -- rust` (six files, including tests).
   Keep newer engine logic: only the eager heartbeat admission guard and
   message change there. Do not replace the engine file or repeat `072527c07`.
2. From `334345158` take `activity_standalone_retry.go`, `activity_timeout_retry.go`
   and `activity_timeout_budget.go` under `evals/cmd/evals`, plus only the
   `standalone_timeout_retry` isolation and routing hunks in `global_restore.go`.
   The commit alone does not add the inherited timeout fixture or selectors.
3. Merge the shared `history-standalone-retry.yml` inputs, matrix, build and
   marker gates from `334345158`, preserving any additional cases. Take its
   manual `history-retry-twenty.yml` caller. Skip `1127708ba` (push trigger
   only). Do not count the independent `555b80da9` or `550cdf740` extensions
   in this result or overwrite them if already integrated.

## Integrated verification

Actions `52189149529` passed 20/20 on `666fac346a32952c7aa26e4553443c2d8d32107a`.
All four original and replacement owner pairs passed cancellation and exhaustion
(8 jobs). Heartbeat and StartToClose passed on both owners for same-owner
retry, takeover and insufficient budget (4 jobs each). The manual caller and
three fixtures match `334345158`. The shared workflow keeps the additional
branch triggers. The engine retains the newer validity logic and admits eager
retryable heartbeat timers. Separate timeout cancellation and pre-expiry
budget takeover remain outside these twenty jobs.

Full CI `52189152412` passed on that same revision, including workspace checks,
Go harness, protobuf comparison, default PostgreSQL swaps and isolated Worker
controls. The optional timing audit and dedicated Matching jobs were skipped.

## Why the budget comparison allows size drift

The original budget run `52123298021` passed two of four jobs. Both Go jobs
failed response equality before the SQL checks. Run `52125827056` at
`7db68baa4` passed all four with the same Rust tree as `d008686d6`. Go jobs
`161181015319` and `161181015397` observed a 25-byte increase in the size
estimate after stale completion. The estimate then stayed stable through
polling. The comparison allows two positive estimates to differ only when
the SQL columns, outcome and all other information fields match. The observed
25 bytes are not a threshold. Run `52189149529` later verified the combined
matrix on one revision.

## M2 seven-routes verification

[Actions 52360564540](https://github.com/auenkr/temporal-rs/actions/runs/52360564540)
passed all 20 jobs on attempt 1 at `57af76e43f876038c0730bba64927a7d6be6de21`.
The timeout groups each passed 4/4 for same-owner retry, takeover and
insufficient budget across Heartbeat and StartToClose. The failure group
passed 8/8 across both initial and replacement owners for cancellation
and exhaustion. This run excludes timeout-driven cancellation and
pre-expiry budget takeover.

Earlier run `52360120528` stopped all 14 Rust jobs at the formatting gate.
Moving the eager module declaration after describe fixed the ordering.
The successful run repeated the full matrix on one SHA with the same gates.
