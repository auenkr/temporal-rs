# Standalone activity forks during promotion and failback

Branch `wip/m5-standalone-divergence` starts at 8c9254f30. Dispatch `namespace-smoke.yml` with `global_restore=true` and `history_case=activity_failback_divergence`. The original active History varies between Go and Rust. Standby History and all other services use Go 6f1263af4e13f70502187053004d4680d582e043. The workflow failback guards run before the independent standalone trial.

Run 52117428545 stopped at the single-relay isolation check before exercising either branch. The new guard validates both relay sources and loopback targets. Pair 52119041657 passed at 79d2c07b4053761f52c6ae1a73b86369a10e268b. CI 52117884605 passed its check job on f1b101470 before the fixture guard edit. There was no pre-fix runtime comparison of branch behavior.

| Observed task | Go job 161159389019 | Rust job 161159388659 |
| --- | --- | --- |
| Run | 01a2b7d3-1eeb-7324-a884-95b62dc59b95 | a89a1a03-4fab-4937-95f3-be11f1d1320f |
| Held version 1 mutation at count 2 | 1048581 | 1048579 |
| Winning version 2 snapshot at count 2 | 1048579 | 1048577 |
| Held version 2 mutation at count 3 | 1048581 | 1048579 |
| Winning version 11 snapshot at count 3 | 1048585 | 1048581 |
| Completion from version 11 count 3 | 1048589 | 1048583 |

Task IDs are local to each sender. Both cells shared a durable eager start. In each round the outgoing owner recorded a distinct heartbeat with the original token. The relay held its unmodified frame and the other database stayed unchanged. After native promotion the new owner wrote a different payload at the same transition count. Before releasing the late mutation, both cells reported the winning details and exact heartbeat count. PostgreSQL data and node transition matched the winning wire node. After the late task was acknowledged, ordered CHASM rows and execution record versions in both databases were unchanged. Both cells reported two winning heartbeats and the exact completion result. No application writes were retried or deadlines extended.

Rust previously required the entire local lineage to be covered by any replacement and rejected losing references. It now permits a full snapshot from the current higher-version owner for a running eventless activity with a shared initial version and increasing source history. Partial mutations still cannot replace a fork. A stale reference from an older owner has no events to backfill and is acknowledged without a write, matching Go's empty-event backfill path. The Rust log recorded the switch from [(1,2)] to [(1,1),(2,2)] and rejection of (2,3) against (11,3).

Coverage is limited to a shared existing run, same-count competing eager heartbeats, full winning snapshots and late losing mutations. Missing initial state, conflicting closed executions, verification-only stale references and divergent partial repair are separate cases.
