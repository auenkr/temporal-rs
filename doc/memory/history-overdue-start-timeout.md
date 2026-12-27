# Standalone StartToClose already due at promotion

M2: layer `99054a38a..4636db0cd18fcbca80dc0a6c9bbe7370ce5f12e6` and this note on the promoted-start-timeout branch. Dispatch `history-overdue-timeout.yml`. Pinned Go 6f1263af4e13f70502187053004d4680d582e043 starts one eager attempt with maximum attempts one, StartToClose 20s and ScheduleToClose 5m. Only standby History varies. A disposable Go build overlay on the original owner alone defers each matching active timer invocation before lock acquisition for up to 12s and returns a retryable error for ownership re-evaluation. No standby injection, clock changes, database edits or synthetic close.

Baseline 52135221455 at 0cb5a367 passed Go job 161211103946. Rust job 161211103680 persisted the correct physical timer and stayed open past the deadline but still reported Running after the 90s promoted wait. The standby executor rejected all CHASM pure tasks as NotPorted. Standalone pure timers now use the ordinary standby retry/discard policy with their own archetype for the run lookup. Closed or missing executions no longer need a retry. Promotion routes the queued work to the existing active executor. Other CHASM archetypes, local retry and timeout generation are unchanged.

Actions 52136551529 passed both jobs at 4636db0cd. Times UTC on 2026-12-27:

| Standby | Job | Run | Due | Closed |
| --- | --- | --- | --- | --- |
| Go | 161215398706 | 01a2b84f-d128-7466-97a6-946c89664c86 | 16:23:08.360 | 16:23:14.241 |
| Rust | 161215399067 | 01a2b850-cc57-7113-a215-b5ae36e8e012 | 16:24:12.663 | 16:24:23.048 |

At least five seconds past deadline and before promotion, both cells still reported Running with no close time or outcome and unchanged ordered CHASM rows plus db_record_version. The promoted owner then persisted one Outcome at v2/count 2, attempt one, exact StartToClose failure and MaximumAttemptsReached. A second read 12 seconds later matched the same close and durable rows including db_record_version. Rust closed later than Go in this pair; no latency parity claim. This is bounded observation, not proof beyond the standby discard window, reverse replication, restart or multi-attempt behavior.

## Completion replicated before promotion with the timer overdue

Layer `wip/m2-overdue-completion` on `0eef30d04`. The prior overdue case
promotes an open attempt. The incremental completion case uses a four-minute
deadline. Dispatch `history-overdue-completion.yml` for the intersection.
It reuses the original Go owner timer gate and the existing failback guards.
Only standby History varies against pinned Go `6f1263af4e13f70502187053004d4680d582e043`.

[Actions 52137757021](https://github.com/auenkr/temporal-rs/actions/runs/52137757021)
tested `68e66072c96bfbe951162450ab6e4002da79c023` on disposable PostgreSQL.
Go job 161219288119 passed on attempt one. Rust job 161219288357 timed out
waiting for the pre-promotion Matching partition to unload before this case
started. The unchanged failed-job rerun passed as 161223980727. No deadline
or guard changed. Times below are UTC on December 27, 2026.

| Standby | Run ID | StartToClose due | Completed |
| --- | --- | --- | --- |
| Go | 01a2b85e-4aca-781e-9707-d5900c061ebf | 16:38:57.002 | 16:39:02.124 |
| Rust | 01a2b866-5160-751c-8f79-06a5b1bc75fe | 16:47:42.976 | 16:47:48.094 |

Both cells stayed Running with unchanged rows five seconds past the deadline.
The original owner accepted the eager task token once. The exact serialized
standby timer appeared once both before completion and after the result and
Outcome replicated. Only then did the fixture promote to version 2 and probe
all four shards. On both cells, immediately after promotion and again 12s
later, Describe showed attempt one Completed with the same result, identical
close time and no failure. Each database retained its own ordered CHASM paths,
metadata, data and execution db_record_version. The single Outcome stayed at
version 1, transition count 2. No Rust change was warranted.

This bounds durable outcome stability. Physical timer presence does not prove
a particular executor invocation or queue acknowledgment. The test excludes
restart, later retries, other stores and changes beyond the observation window.
