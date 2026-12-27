# Standalone retry validity with Rust active History

[Actions 52134478832](https://github.com/auenkr/temporal-rs/actions/runs/52134478832) passed at `43e123ae65da93b5464e794b860d771d9ef0aff0`. The `history-validity-source.yml` wrapper calls `namespace-smoke.yml` with `global_restore=true`, `history_case=activity_failback_incremental` and `fixture=validity-source`. Both jobs use a Go standby and isolated PostgreSQL. Go is pinned to `6f1263af4e13f70502187053004d4680d582e043`.

| Active History | Job | Artifact | Attempt 2 | Attempt 3 |
| --- | --- | --- | --- | --- |
| Go | 161208731802 | 17986705124 | mutation 2 | mutation 4 |
| Rust (`activity-receiver` sets `receiver-reverse`, active PID 6344) | 161208731574 | 17986655808 | snapshots 2 then 3 | snapshots 5 then 6 |

Run 52131502349 stopped at the first Rust transition because the fixture assumed the first replication event carried the queued reference. Run 52133630868 distinguished two snapshots. Rust schedules the delayed retry and later persists its transfer dispatch. The root transition advances at dispatch while the attempt count and stamp stay fixed. The final run showed this twice, with started stamps 1 and 2 respectively. Matching referenced transitions 3 and 6 at failover version 1. Go referenced 2 and 4. The extra Rust writes and full snapshots remain a replication difference. No validity failure justified a runtime change.

Both jobs retained stamp 2 alongside stamp 3 in Matching storage. Selecting the highest task ID across partitions could miss the current retry. Read the unique queue across both task tables and select the expected stamp. Verify the namespace, business ID and run before using the original component bytes. The relay permits earlier transitions through and holds the exact Matching transition. It preserves response batching. The SQL barrier after release checks the final persisted execution transition because Scheduled alone may already describe the intermediate state.

Each job made ten direct IsActivityTaskValid calls with retries disabled. For each retry the active returned true, the held standby returned Unavailable `stale state, please retry`, and the caught-up standby returned true. Standby CHASM rows and record version stayed unchanged across each validation. Real pickup returned identical reference bytes and stamp. Both peers then returned false after Started replicated. This covers eager-origin attempts 2 and 3 through pickup. It does not cover promotion, terminal completion, or in-call convergence.

Use `8b9bf2593..43e123ae6` plus this note if the previous validity-lag fixture is integrated. Otherwise include `8b9bf2593` on combined retry base `4bb27be27`. No passive importer or runtime changes. The separate Go-source Rust-standby selector was not rerun here.
