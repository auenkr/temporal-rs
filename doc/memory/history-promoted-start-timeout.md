# Replicated eager StartToClose after promotion

M2: take `4bb27be27..547939cdac035889ca0e8637edc171c15173a74b` from `t3/history-promoted-start-timeout` plus this note. The base already has the local executor. The only production edit is in `import_standalone`: on initial running eager import with maximum attempts one, materialize the first root pure timer if it is StartToClose. Mark it physically created without changing its logical stamp, deadline or transition. Do not call the local scheduling helper, which would restamp the root. On branches with the Import enum, use `matches!(mode, Import::Create)` instead of `!incremental`. Do not schedule again on mutations.

Actions 52133683025 passed both jobs on 547939cda, including formatting checks. Dispatch `history-promoted-timeout.yml` to repeat. Go 6f1263af4e13f70502187053004d4680d582e043 starts a real eager activity with StartToClose 20s, ScheduleToClose 5m and maximum attempts one. Only standby History varies. Before promotion, the standby must expose the original running attempt and have exactly one matching PostgreSQL CHASM pure timer for the namespace, business ID, run, activity archetype 3332429922 and expected physical visibility timestamp. No timer injection, clock manipulation or worker response.

| Standby History | Job | Run | Logical due / queue / close, UTC 2026-12-27 |
| --- | --- | --- | --- |
| Go | 161206204442 | 01a2b83e-08a7-72b5-b96f-22498144233d | 16:03:42.919217655 / .920 / .921676571 |
| Rust | 161206204090 | 01a2b83e-0ed4-72dc-bf19-c53aef4f456a | 16:03:44.500234991 / .501 / .503856975 |

Both clusters observed promotion before the deadline, with ownership probes across four shards. The promoted owner reported attempt one TimedOut with exact StartToClose failure and MaximumAttemptsReached. Persisted Outcome metadata on that owner was v2/count 2, distinguishing a native close from a former-owner timeout.

52131434512 failed at harness compilation (embedded restoreCluster initializer); the incidental demotion workflow 52131434582 also ran on that superseded revision. 52132186685 showed the physical timer on both sides but the fixture incorrectly floored the deadline. Pinned `go/service/history/shard/task_key_generator.go` adds one millisecond then truncates to milliseconds. The passing comparison checks equality to that value, not a tolerance. No unpatched runtime baseline was run; the missing enqueue was identified by source inspection.

Scope excludes overdue-before-promotion behavior, restarts, reverse replication, heartbeat renewal, ScheduleToStart, local retry changes and multi-attempt execution. The separate demotion suite was not rerun; the paired fixture runs the existing failback guards before its standalone case.

## Integrated verification

Actions [52234199422](https://github.com/auenkr/temporal-rs/actions/runs/52234199422)
passed on `1fb87fa38` over pickup and renewal candidate `9b523e52f`. The
receiver uses `matches!(mode, Import::Create)` after checking the eager,
started, first-attempt snapshot. Only a running import with maximum attempts
one and a leading StartToClose timer enqueues the wake. Neither mutations nor
replacement snapshots enter this path.

Go job 161528652615 and Rust job 161528652902 both logged failover version 2,
transition count 2 and MaximumAttemptsReached. The fixture verified the exact
physical wake before promotion and the terminal outcome on the new owner.
Delayed membership and failover run 52234199413 passed all eight comparisons
on the same revision. Four conditional bootstrap jobs were skipped.
These runs did not execute the local pickup and renewal matrix.
