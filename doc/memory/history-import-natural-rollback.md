# Import crash: autonomous rollback before restart

From `f254aa62c`, `IMPORT_NATURAL_ROLLBACK=true` reuses the handler crash case. Unlike `wip/m2-import-lock-takeover` (manual gate release with replacement already waiting), there is no release signal or replacement until the old backend and transaction marker disappear. Unlike the forced rollback control, the trigger sleeps four seconds then returns NEW normally. No exception, cancellation or backend termination in this case. The trigger is restricted to the target run. Before SIGKILL the observer identifies its marker holder in PgSleep.

Actions `52175468813` at `58ec156f3ca1e68950efb372a5dde6772ecb8922` passed all four jobs on PostgreSQL 17.5 including the existing forced, lost-response, interrupted and full controls. Elapsed from immediately before History SIGKILL except the restart column:

| History | Job | Unavailable ms | Last held s | Both absent s | Restart to verified s | Kill to verified s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Go → Go | 161340330533 | 6.90 | 3.696 | 3.843 | 6.656 | 10.636 |
| Go → Rust | 161340330878 | 7.24 | 3.801 | 3.940 | 6.747 | 10.813 |
| Rust → Go | 161340330979 | 6.64 | 3.741 | 3.889 | 6.663 | 10.692 |
| Rust → Rust | 161340330899 | 6.71 | 3.765 | 3.900 | 6.936 | 10.945 |

Unavailable did not imply rollback. Last held is the start of the last poll seeing both marker and backend; both absent is the end of the first poll seeing neither. One observation per pair including SQL polling overhead and the remaining imposed sleep, not general disconnect latency or a performance ranking.

Before replacement: zero execution/current rows and four unchanged staged nodes. The original token committed once on the replacement with no applied events or returned token. Another crash and cold replay on the original implementation returned AlreadyExists, stable record version 2, next event 6, write version 1, identical execution and physical history digests and exact source batches at `[1 3 4 5]`. No Rust change indicated. For M2 take `58ec156f3` on this base; reconcile the gate manually if integrating with the separate overlapping takeover variant.
