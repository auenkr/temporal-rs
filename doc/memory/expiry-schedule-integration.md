# Execution deadlines and pending schedule updates

Candidate 8e010e3354ef88b4b5b22e78ffc011abae32b6fc on
wip/dec30-expiry-schedule-37b45c44f starts at 37b45c44f above main
3d0ee012d. Both ranges descend from the specified bases. All six schedule
files match 0c476952e..b65dbed11 at the tip. Across the five History
paths from 776502a5b..dfe8e04a8 the only difference from the tip is
the retained Clippy correction in the timeout test. The backfill workflow
adds two optional selectors with retry_cutoff taking precedence over
execution_expiry. Both default off. Earlier backfill cases, shared
caches, attempt selection and production admission checks are intact.

## Focused source evidence

- [Execution expiry](history-state-execution-expiry.md) passed
  [52799087503](https://github.com/auenkr/temporal-rs/actions/runs/52799087503).
  The run and execution deadlines must match and the recorded close must
  be at or after the execution deadline.
- [Retry cutoff](history-state-retry-cutoff.md) passed
  [52801144534](https://github.com/auenkr/temporal-rs/actions/runs/52801144534).
  Before execution expiry, the capped delay must carry the next attempt
  strictly past the deadline. Equality allows retry.
- [Schedule update](schedule-selected-handover.md) passed
  [52786975608](https://github.com/auenkr/temporal-rs/actions/runs/52786975608).
  The eval-scheduler-chain exception allows a notes-only change on a
  paused manual schedule with a pending leader and deferred waiter.
  Production still rejects updates with buffered starts.

## Combined Actions verification

The CI API returned zero matching runs before one full=true dispatch of
[52804406541](https://github.com/auenkr/temporal-rs/actions/runs/52804406541).
The standard matrix does not rerun these focused backfill or schedule cases.

Attempt 1 passed in 25m38s including queue time, 17:38:38–18:04:16 UTC
on 2026-12-30. Twelve jobs passed. Only affected was skipped by design.
[Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52804406541/job/163449854111)
passed formatting, strict Clippy, build, tests and Go comparisons. The
logs confirm all ten remote snapshot tests passed, including
execution_timeout_requires_the_actual_deadline and
retry_cutoff_uses_strict_deadline_and_capped_backoff. The protobuf
comparison matched 9,893 messages.

[Final verification](https://github.com/auenkr/temporal-rs/actions/runs/52804406541/job/163465225912)
selected all eight attempt-1 directories. Each of the 23 reports passed
the same 22 scenarios across 16 distinct service configurations. All ten
artifacts belonged to the tested revision and were unexpired at review.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163449854111 | 710 | none |
| Build Go | 163449854620 | 149 | 18263841698 |
| Build Rust | 163449854693 | 848 | 18265255070 |
| rust_history | 163459540521 | 543 | 18264023750 |
| rust_frontend_history | 163459540593 | 567 | 18264522186 |
| rust_together | 163459540606 | 565 | 18265825443 |
| rust_frontend | 163459540628 | 566 | 18265500748 |
| rust_frontend_matching | 163459540670 | 548 | 18264966810 |
| rust_history_matching | 163459540676 | 550 | 18263609450 |
| rust_matching | 163459540677 | 549 | 18262819919 |
| baseline | 163459540717 | 407 | 18265285539 |
| All combinations passed | 163465225912 | 7 | none |
