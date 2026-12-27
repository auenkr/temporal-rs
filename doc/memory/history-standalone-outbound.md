# Standalone activity replication from Rust to Go

`wip/m5-standalone-outbound` starts at e9ae74a85 and supersedes the earlier inbound note's snapshot-only sender limitation. Dispatch `namespace-smoke.yml` with `global_restore=true` and `history_case=activity_failback_outbound`. The first paired run 52107128986 passed at 4b732811e0a8469d5a24a77122fe4c2438967ac9. Actions 52107132508 formatted it at fe0aa46b3be35a22a5eb5a9bef251487c728bc8d. CI 52107374960 covers the formatted tree.

Go job 161121395567 used run 01a2b774-e4f0-7531-8200-16368dd7c327. Rust standby History job 161121396009 used run ca2d9992-c9dd-4e66-851f-700fb657230c. Go is pinned at 6f1263af4e13f70502187053004d4680d582e043. The original active Go cell receives the promoted version 2 owner's stream and takes ownership back at version 11. A loopback Admin relay observes the stream without changing tasks, reader acknowledgements or watermarks.

| Transition | Go source task and nodes | Rust source task and nodes |
| --- | --- | --- |
| Initial state | 1048618, mutation from zero, 5 | 1048604, snapshot, 5 |
| Heartbeat from 1 to 2 | 1048625, 3 | 1048608, 1 |
| Heartbeat from 2 to 3 | 1048627, 3 | 1048610, 1 |
| Completion from 3 to 4 | 1048631, 4 | 1048612, 3 |

The observer requires increasing source task IDs, the exact exclusive base and new transition in failover version 2, and absence of unchanged RequestData on updates. It decodes the heartbeat or outcome and checks the payload and node transition against PostgreSQL in both cells. Each heartbeat's count, details and timestamp must converge before the next write. The terminal replay must return the exact typed NotFound. The ordered CHASM rows remain unchanged after replay and after Go takes ownership back. Both jobs also checked all six terminal outcomes and the original workflow failback guards. There were no write retries or deadline changes.

The sender retains up to 512 recently sent activity transitions per peer and shard stream. Only a task strictly below the acknowledged inclusive low watermark can provide a base for that execution. The existing mutation eligibility check requires transition ancestry, a usable tombstone window and no intervening history break. First or forced sync, missing or evicted bases, reconnects and unsafe bases use snapshots. The paired run demonstrates the cold snapshot and successive acknowledged mutations. Eviction, reconnects, forced replication, unacknowledged bursts and history forks were not independently injected. The test compares selected durable nodes and public outcomes, not complete byte identity of the two senders. Rust updates fewer nodes and still lacks general CHASM timer, retry and non-eager dispatch support.
