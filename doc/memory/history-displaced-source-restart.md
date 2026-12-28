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

## Continuous Rust receiver

Branch `wip/m5-displaced-source-restart-rust-receiver` extends `5b9e7d719`. Actions 52164525208 passed at `0764c33a95299fee6d5c0340f1b53bcb6660c9db` with `fixture=displaced-source-restart-rust`. Both jobs verified the active Rust History executable and PID before the conflict, during standby source downtime and after original-token completion. The Go receiver controls above were reused.

| Observation | Go source job 161304958816 | Rust source job 161304958463 |
| --- | --- | --- |
| Continuous Rust receiver PID | 24563 | 24969 |
| Source PID | 24643 → 25218 | 25049 → 25651 |
| Stream | 3 → 6 | 2 → 7 |
| Withheld exclusive watermark | 1048593 | 1048582 |
| Start, heartbeat slots, termination | 1048587, 1048590, 1048592, 1048596 | 1048577, 1048579, 1048581, 1048583 |

Go rebuilt from transition zero and verified counts 2, 3 and 4. Rust replayed four full terminal snapshots at count 4. Neither reused a stale base. Each replacement stream reached exclusive 2097152. Both jobs observed one repair from version 2 count 1 through winner completion, exact heartbeat and conflict outcome, Completed/Terminated record 3 throughout recovery and unchanged winning pointer and rows until completion. No production fix was needed. This extends the single source crash case to Rust receivers with surviving PostgreSQL. Simultaneous loss of both processes remains untested here.

### M2 with continuous Rust receiver

[Actions 52326581032](https://github.com/auenkr/temporal-rs/actions/runs/52326581032) passed at 9c43c2768. Go source job 161834549498 restarted PID 6400 → 6984 with Rust receiver 6323 unchanged. Rust source job 161834549066 restarted PID 7237 → 7779 with Rust receiver 7152 unchanged. Streams 6 and 8 respectively reached exclusive 2097152 with one sync and one repair through completion using the original token. The workflow remains available manually.

## Cross-language source replacement before acknowledgment

`wip/m5-displaced-source-swap` extends `82f24b9a6`. Actions 52166395415 passed at `56dee305274af0875e99cbbd941604aa5f6dee2c` with `fixture=displaced-source-swap`. Both jobs kept Rust receiver History alive and replaced only standby History on the original database. Compare with same-language restarts in 52164525208 above. The relay chooses its replay checks from the replacement language.

| Observation | Go → Rust job 161310996014 | Rust → Go job 161310995698 |
| --- | --- | --- |
| Continuous Rust receiver PID | 23191 | 24817 |
| Source PID | 23273 → 23829 | 24901 → 25500 |
| Stream | 4 → 7 | 4 → 8 |
| Withheld exclusive watermark | 1048611 | 1048609 |
| Start, heartbeat slots, termination | 1048606, 1048608, 1048610, 1048614 | 1048604, 1048606, 1048608, 1048610 |

Rust read Go's queue and regenerated four count 4 terminal snapshots. Go read Rust's queue and sent a mutation from count zero followed by verification of 2, 3 and 4. Each matched its own restart control. Both reached exclusive 2097152 without stale base reuse. Exactly one repair from version 2 count 1 occurred through original-token completion. The loser retained the exact heartbeat and termination at record 3 across downtime and replay. The winner's pointer including xmin and rows stayed unchanged until completion. No production fix was needed. This pair covers one source replacement with a live Rust receiver and surviving PostgreSQL. It does not exercise a fixed Go receiver or concurrent crashes.

### Integrated source swaps

[Actions 52329218280](https://github.com/auenkr/temporal-rs/actions/runs/52329218280) passed at c1181bedf. Go→Rust job 161843626178 kept Rust receiver PID 6430 and regenerated four terminal snapshots on stream 7. Rust→Go job 161843626581 kept Rust receiver PID 7411 and rebuilt from zero on stream 12. Both reached exclusive 2097152 with one repair through original-token completion. The manual workflow selects the expected replay format by replacement implementation. These results cover a single sender replacement with a continuous Rust receiver and intact PostgreSQL.

## Cross-language source replacement with continuous Go History

Branch `wip/m5-displaced-source-swap-go-receiver` extends `2c54c95fc`. Actions 52167994520 passed at `9166c12dd768f4a54e3001f2ac886c7db5cffe59` with `fixture=displaced-source-swap-go`. Only these two jobs ran the comparison. The receiver executable and PID were checked before conflict, during source downtime and after completion. Same-language controls came from 52162912475.

| Observation | Go → Rust job 161316161810 | Rust → Go job 161316161429 |
| --- | --- | --- |
| Continuous Go receiver PID | 23721 | 23922 |
| Source PID | 23825 → 24377 | 24005 → 24616 |
| Stream | 7 → 16 | 7 → 9 |
| Withheld exclusive watermark | 1048622 | 1048593 |
| Start, heartbeat slots, termination | 1048617, 1048619, 1048621, 1048625 | 1048588, 1048590, 1048592, 1048594 |

Rust regenerated four count 4 terminal snapshots from Go's queue. Go rebuilt from count zero and verified counts 2, 3 and 4 from Rust's queue. Both matched the corresponding restart control without stale base reuse. Each reached exclusive 2097152 with one repair from version 2 count 1 through original-token completion. Exact heartbeat and conflict termination persisted at record 3 before, during and after replacement. The winning pointer including xmin and ordered rows remained unchanged until completion.

Together with 52166395415 this covers both source swap directions for each fixed receiver. No production change was needed. These cases use surviving PostgreSQL and one source crash. Concurrent process loss and database loss remain outside this comparison.

### Integrated source swaps with Go receiving

[Actions 52340788004](https://github.com/auenkr/temporal-rs/actions/runs/52340788004) passed at 2da4134b0. Rust→Go job 161883298035 retained Go receiver PID 6347 on stream 11. Go→Rust job 161883298485 retained Go receiver PID 6300 on stream 10. Each replacement reached exclusive 2097152 with one sync and one repair through original-token completion. Together with 52329218280 this covers both source swap directions with each receiver implementation kept running. Simultaneous receiver and source loss remains outside these tests.
