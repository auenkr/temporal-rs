# Displaced repair across a source History crash

`wip/m5-displaced-source-restart` extends `7802b4d09`. Focused Actions run 52162912475 passed both jobs at `66007d2d015acf4507ed6c31c1e84ed6d4eb7f52`. The receiver stayed on Go throughout. Only standby History varied, with Go pinned at `6f1263af4e13f70502187053004d4680d582e043`. The workflow uses `fixture=displaced-source-restart` and `history_case=activity_failback_displaced`.

The relay delivered heartbeat 3 before 2, held termination and withheld the covering reader acknowledgment. After one SyncWorkflowState from version 2 count 1 and durable termination on the receiver, the fixture killed and reaped the isolated source History, canceled the blocked stream and checked receiver rows while the source was down. It verified the replacement executable and a new PID on the same database. Both sources replayed even the start slot, so neither could rely on the earlier stream's conversion history.

| Observation | Go job 161299802937 | Rust job 161299803222 |
| --- | --- | --- |
| Source PID | 24165 → 24742 | 23267 → 23871 |
| Stream | 8 → 16 | 6 → 12 |
| Withheld exclusive watermark | 1048584 | 1048582 |
| Start, heartbeat slots, termination | 1048579, 1048581, 1048583, 1048587 | 1048577, 1048579, 1048581, 1048583 |
| Replacement exclusive watermark | 2097152 | 2097152 |

Go emitted a start mutation from version 2 count zero carrying the latest heartbeat and termination, then verified counts 2, 3 and 4. Rust regenerated four full count 4 snapshots with the exact heartbeat and outcome. No stale mutation base appeared. Both receivers retained Completed/Terminated record 3, the winning pointer including xmin and the winning rows until completion with the original token. Both ended with exactly one repair. The watermark jump covers the old slots after shard reacquisition and does not count delivered tasks.

No production change was needed. This covers a single process crash with PostgreSQL intact and a live Go receiver. It does not cover simultaneous crashes, database loss, a Rust receiver or wire identity. No application retries or deadline changes were added.

## M2 integration

[Actions 52321542190](https://github.com/auenkr/temporal-rs/actions/runs/52321542190) passed at d91eb349f. With the Go receiver live, Go source job 161817298514 replaced PID 6418 with 7009 and replayed from base 2:0 followed by verification counts 2, 3 and 4 on stream 11. Rust source job 161817298925 replaced PID 6598 with 7174 and replayed four 2:4 snapshots on stream 16. Both reached exclusive 2097152 with one repair and completed the winner using its original token. The restart selector keeps the source on standby by excluding this case from receiver reversal. The workflow remains available manually.
