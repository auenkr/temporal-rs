# History retry timeout integration

Candidate 3d56c2793fd0396a791f9013bcaf843afceb8755 on
wip/dec30-retry-timeout-8dc3090b3 applies 543597782..c48b8f472 above
[corrected terminal tails and schedule patches](tails-schedule-integration.md)
8dc3090b3. The only difference from the source tip across the six touched
paths is the omission of the redundant default update in the timeout test.
The two new backfill selectors default off. Existing terminal cases and
the baseline, restart and promotion matrix remain available. The shared
cache actions and attempt-aware verifier are unchanged.

## Focused source evidence

- [Completed retry](history-state-timeout-retry.md) passed
  [52789217542](https://github.com/auenkr/temporal-rs/actions/runs/52789217542).
  All six three-run delivery orders kept the completed retry current.
- [Exhaustion](history-state-timeout-exhausted.md) passed
  [52791165398](https://github.com/auenkr/temporal-rs/actions/runs/52791165398).
  Both receivers covered all six three-run orders and the forward and
  reverse four-run orders. Other four-run permutations remain untested.

The supported timeout occurs before the first task starts on a continued
run. The new checks distinguish a retry link, finite retry exhaustion and
no retry policy. Neighboring runs must agree on the attempt sequence,
start-to-close failure and policy limit. Standalone timeout roots, cron,
execution-wide expiration and timeout after task start remain excluded.

## Combined Actions verification

The CI API returned zero matching runs before one full=true dispatch of
[52795058175](https://github.com/auenkr/temporal-rs/actions/runs/52795058175).
The standard matrix does not repeat the focused backfill selectors above.

Attempt 1 passed in 21m54s from 16:46:29 to 17:08:23 UTC on 2026-12-30.
No retry was requested. Twelve jobs passed. Only the affected selector
was skipped by design. [Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52795058175/job/163417924665)
passed formatting, strict Clippy, all-target build, workspace tests and Go
comparisons. Logs confirm all six remote snapshot guards passed, including
run_timeout_requires_consistent_retry_state_and_link. The protobuf check
matched 9,893 messages.

[Final verification](https://github.com/auenkr/temporal-rs/actions/runs/52795058175/job/163431250614)
selected all eight attempt-1 directories. Each of the 23 reports passed
the same 22 scenarios across 16 service combinations. All ten artifacts
were unexpired and associated with the tested SHA at review.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163417924665 | 784 | none |
| Build Go | 163417924944 | 116 | 18260051077 |
| Build Rust | 163417925376 | 685 | 18259833769 |
| rust_frontend | 163424928637 | 611 | 18261077962 |
| rust_frontend_history | 163424928674 | 549 | 18260359507 |
| rust_history | 163424928772 | 580 | 18260971351 |
| rust_frontend_matching | 163424928773 | 558 | 18259384929 |
| rust_matching | 163424928810 | 550 | 18260137430 |
| baseline | 163424928818 | 401 | 18259808219 |
| rust_together | 163424928862 | 527 | 18260068098 |
| rust_history_matching | 163424928938 | 544 | 18261650132 |
| All combinations passed | 163431250614 | 6 | none |
