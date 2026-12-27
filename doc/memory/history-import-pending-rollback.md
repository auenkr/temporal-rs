# Replacement contention before autonomous rollback

Delta from `6242b5b90`: `IMPORT_PENDING_ROLLBACK=true` starts replacement History after the original RPC returns Unavailable, while the old run-specific AFTER INSERT sleeps for 11 seconds. The statement returns NEW without any release, exception, cancellation or backend termination. Cleanup runs only after observing rollback on the successful path. Unlike the four-second natural control, startup overlaps the transaction. Unlike `c54ed489a`, the observer never signals a sequence.

Actions `52177802635` at `606af02441e8e2e3fa552f1db50626db9209c23d` passed with PostgreSQL 17.5. Seconds from just before History SIGKILL, one observation per pair:

| History | Job | Old backend → waiter | Wait confirmed | Backend and marker absent | Commit verified |
| --- | --- | --- | ---: | ---: | ---: |
| Go → Go | 161347931627 | 2117 → 2268 | 5.535 | 10.928 | 16.386 |
| Go → Rust | 161347931592 | 1771 → 1937 | 5.667 | 10.895 | 16.628 |
| Rust → Go | 161347931610 | 1690 → 1870 | 5.586 | 10.886 | 16.815 |
| Rust → Rust | 161347931391 | 1472 → 1673 | 6.019 | 10.911 | 16.768 |

Every waiter was blocked on transactionid for `SELECT range_id FROM shards WHERE shard_id = $1 FOR UPDATE`. `pg_blocking_pids` identified the original marker holder. The same dependency bracketed independent checks of zero execution/current rows and four unchanged staged nodes. The test rechecks staging after rollback and startup, then commits the unchanged token once. Cold replay returned AlreadyExists, stable execution and node hashes, record version 2, next ID 6, write version 1 and exact original batches `[1 3 4 5]`.

M2: take `606af0244` after `58ec156f3`. Retain forced rollback and four-second restart-after-rollback modes. If `c54ed489a` is present, share the waiter check but keep its sequence release exclusive to that manual mode. The matrix also passed lost-response, interrupted and full import controls. No Rust change. This measures startup contention, not simultaneous commit RPCs; times include the imposed sleep and polling.
