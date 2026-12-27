# Standalone activity takeover before the first Matching send

Actions `52165555703` passed at `1934c90aec688ede30077da4ff53aafc0c023b86` on `wip/m5-unsent-transfer`. The fixture-only delta starts from `27279daa2`. The already-stored backlog control in `52162989457` covered a later boundary. Here the original process dies with a committed transfer and no task in either Matching store.

| History change | Job | Original → replacement PID | Transfer ID |
| --- | --- | --- | --- |
| Go → Go | 161308293158 | 23124 → 23288 | 1048588 |
| Go → Rust | 161308293254 | 23901 → 24090 | 1048577 |
| Rust → Go | 161308293194 | 23636 → 23805 | 1048577 |
| Rust → Rust | 161308292932 | 25581 → 25745 | 1048577 |

`delivery-unsent-*` uses disposable PostgreSQL clusters and pinned Go `6f1263af4e13f70502187053004d4680d582e043` for Frontend and Matching. `unsent-transfer.py` instruments the Go Matching client through a build overlay and the Rust transfer processor in the disposable runner checkout. Only isolated active History receives `TRANSFER_PHASE`. Before sending, it records the PID, unique queue and stamp, then blocks the original process. The replacement records the same boundary and continues normally.

The fixture starts a non-eager activity with maximum attempts one. Before SIGKILL it requires execution version 2, one physical activity dispatch matching the logical root task by payload, transition and offset, the expected namespace, activity, run and stamp, and zero queue rows across `tasks` and `tasks_v2`. It verifies the replacement executable and sole History listener. In each job the replacement produced one observed stamp-1 Matching row with transition 1 and preserved the scheduled CHASM rows and version byte-for-byte.

A public worker poll received the real token matching that queue reference. Its timestamp, worker and nonempty start request ID were persisted at version 3. Another worker's five-second poll returned empty OK with unchanged rows. The original token completed at version 4 with one successful Outcome and matching public result. Identical and conflicting completions returned typed NotFound with unchanged storage. This measures a single partition, one process replacement on the active database and a bounded second poll. It does not prove arbitrary future suppression, a send acknowledged before failure, or namespace promotion.
