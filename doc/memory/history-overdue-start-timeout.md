# Standalone StartToClose already due at promotion

M2: layer `99054a38a..4636db0cd18fcbca80dc0a6c9bbe7370ce5f12e6` and this note on the promoted-start-timeout branch. Dispatch `history-overdue-timeout.yml`. Pinned Go 6f1263af4e13f70502187053004d4680d582e043 starts one eager attempt with maximum attempts one, StartToClose 20s and ScheduleToClose 5m. Only standby History varies. A disposable Go build overlay on the original owner alone defers each matching active timer invocation before lock acquisition for up to 12s and returns a retryable error for ownership re-evaluation. No standby injection, clock changes, database edits or synthetic close.

Baseline 52135221455 at 0cb5a367 passed Go job 161211103946. Rust job 161211103680 persisted the correct physical timer and stayed open past the deadline but still reported Running after the 90s promoted wait. The standby executor rejected all CHASM pure tasks as NotPorted. Standalone pure timers now use the ordinary standby retry/discard policy with their own archetype for the run lookup. Closed or missing executions no longer need a retry. Promotion routes the queued work to the existing active executor. Other CHASM archetypes, local retry and timeout generation are unchanged.

Actions 52136551529 passed both jobs at 4636db0cd. Times UTC on 2026-12-27:

| Standby | Job | Run | Due | Closed |
| --- | --- | --- | --- | --- |
| Go | 161215398706 | 01a2b84f-d128-7466-97a6-946c89664c86 | 16:23:08.360 | 16:23:14.241 |
| Rust | 161215399067 | 01a2b850-cc57-7113-a215-b5ae36e8e012 | 16:24:12.663 | 16:24:23.048 |

At least five seconds past deadline and before promotion, both cells still reported Running with no close time or outcome and unchanged ordered CHASM rows plus db_record_version. The promoted owner then persisted one Outcome at v2/count 2, attempt one, exact StartToClose failure and MaximumAttemptsReached. A second read 12 seconds later matched the same close and durable rows including db_record_version. Rust closed later than Go in this pair; no latency parity claim. This is bounded observation, not proof beyond the standby discard window, reverse replication, restart or multi-attempt behavior.

## Combined promotion checks on 2026-12-28

[Actions 52240645343](https://github.com/auenkr/temporal-rs/actions/runs/52240645343) passed all four comparisons at `1aa7ec274` atop `0ebb8cf3c`. The integration retained the existing reconnect and divergence SQL checks and included the database record version for overdue reads. The temporary matrix ran both timings before restoring the original overdue caller.

Before-deadline promotion passed Go job 161549080280 and Rust job 161549080722. Overdue promotion passed Go job 161549080718 and Rust job 161549080699. All four logged failover version 2, transition count 2 and MaximumAttemptsReached. Both overdue jobs confirmed a single stable outcome after 12 seconds. The original owner was Go in all cases. The same single-attempt and bounded observation limits apply.
