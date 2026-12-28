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

## M2 queue for cold standby heartbeat renewals

After passive heartbeat wake renewal `a719fb6f2` and the repeated-renewal
fixture `0d8b67a3a` through `2bb913bf4`, queue `t3/history-cold-renewals`
fixture `991b130e8` then evidence `1e80d8d59` once. This last range has no
production changes. Reconcile the promotion fixture, namespace workflow and
History isolation condition in global_restore.go with the validity swap
selectors. Preserve the warm 30s control and separate cold 55s window.

[Source Actions 52146191905](https://github.com/auenkr/temporal-rs/actions/runs/52146191905)
passed Go and Rust warm controls and same-binary cold restarts. Checkpoint
two survived both superseded deadlines. The final heartbeat timeout produced
one outcome at version 2/count 4, stable for 12 seconds. This does not establish
stale timer dequeue or cross-binary restart. Combined verification is pending.

## M2 queue for cross-language standby renewal swaps

After cold renewal evidence `1e80d8d59`, queue `t3/m2-standby-renewal-swap`
fixture `7c0d7f785` then notes `b8635e2f4` once. No production changes.
[Source Actions 52148082027](https://github.com/auenkr/temporal-rs/actions/runs/52148082027)
passed six warm, cold and mixed-binary cases. Preserve exact PostgreSQL
timer row comparisons across replacement, the second checkpoint after
both superseded deadlines, and the final close timestamp and durable rows
at 12 seconds. The single-attempt observation does not establish timer
dequeue order. Combined verification remains pending.
