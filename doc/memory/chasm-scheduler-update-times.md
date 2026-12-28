# CHASM scheduler updates and matching times

The History service now handles UpdateSchedule and ListScheduleMatchingTimes directly. Take the complete range from be268a7e4 exclusive through d59f912d99274207e923b6f12418ae12ee94a1b0 inclusive on t3/m1-chasm-update-times. The intermediate 695b6f2ef failed compilation in [Actions 52229485396](https://github.com/auenkr/temporal-rs/actions/runs/52229485396). The final commit fixes the invoker lookup borrow. Standalone activity routing is untouched.

## Paired evidence

[Actions 52230367650, job 161516568049](https://github.com/auenkr/temporal-rs/actions/runs/52230367650/job/161516568049) passed formatting and scheduler_update_times on disposable PostgreSQL with one iteration per side. [Artifact 18024431647](https://github.com/auenkr/temporal-rs/actions/runs/52230367650/artifacts/18024431647) contains the evals results. Go was pinned to 6f1263af4e13f70502187053004d4680d582e043. Only History changed in the candidate.

| History | Schedule run in SQL | Scheduled start on 2026-12-28 UTC |
| --- | --- | --- |
| Go | 01a2bb1e600a7ce3a0c99d4242c1372d | 05:27:40 |
| Rust | e75e5df58e164378b6509f7bc7f7d6cc | 05:27:55 |

Both implementations returned NotFound for missing and sentinel IDs and FailedPrecondition after deletion. The paused migration began with token 0. A conditional replacement advanced it to 1 and changed the hourly interval to 15 minutes. Replaying the successful request ID with changed notes and a stale token succeeded without changing the persisted schedule, token or update timestamp. A fresh ID with that token failed with mismatched conflict token. Describe returned the saved memo.

Matching uses the scheduler jitter seed and compiled spec independently of the pause flag. The fixture checks each timestamp for exclusive start, inclusive end, a partial interval, equal and reversed bounds, missing end and the 1,000-result limit. No target existed while paused.

The rejected ID could then be used without a token to clear the memo and activate a five-second ALLOW_ALL interval with one action. The update and consumption brought the token to 3. SQL showed one recent action with the expected boundary, target ID and nonempty run ID. Replaying after consumption and waiting through the next boundary left one action, zero budget and exactly one target execution after scheduler deletion. For updated schedules, previous action counts can span several specs. Use the update timestamp, recent scheduled times and generator watermark to avoid replaying old intervals.

## Limits

These are direct scheduler RPCs. Public routing, restart, cross-owner replay, concurrent updates, search attribute replacement, calendar and jitter cases, and multi-fire catch-up after an update remain unverified here. The supported write path requires a settled scheduler with no backfill, outstanding workflow, buffered start, cancellation or termination. Active replacements use the existing fixed UTC interval ALLOW_ALL restrictions. The matching compiler uses the pinned default iteration bound. The earlier [paused-only run](https://github.com/auenkr/temporal-rs/actions/runs/52226899769) did not exercise activation.
