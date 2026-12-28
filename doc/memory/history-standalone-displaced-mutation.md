# Late heartbeat on a displaced standalone run

Branch `wip/m5-standalone-displaced-mutation` starts at 991fb9192. Dispatch `namespace-smoke.yml` with `global_restore=true` and `history_case=activity_failback_displaced`. Only the original active History varies. Peers use Go 6f1263af4e13f70502187053004d4680d582e043.

The relay buffers the old eager start and subsequent stream watermarks until it sees the real heartbeat. After native promotion and a distinct winning start with the same business ID, both current pointers must identify the winner. Release the prefix and heartbeat in order while holding the old termination separately. Read the old run directly from PostgreSQL before releasing termination. Compare the heartbeat bytes and node transition to the wire, decode the execution state, and verify the winner on both cells again. Waiting for an all-shard ack here would also wait for the gated termination.

The first fixture (52131201893) assumed record 2 for the heartbeat. Passive creation already writes record 2. The heartbeat writes 3. A long wait allowed terminal verification on reconnect, so the corrected case also gates terminal verification. In baseline 52132489497 Go passed both directions. Rust rejected task 1048608 with `unsupported noncurrent activity update` at 15:57:31.284 UTC. Verification of transition 2 then fetched later state. PostgreSQL showed Completed/Terminated at record 3, skipping the intermediate state. A final-outcome check alone would miss the gap.

Rust now accepts running state for an existing zombie under the same version precedence, ancestry and mutation base checks. After import it suppresses the run again as Zombie/Running before passive BypassCurrent persistence, matching Go's remote-owner SuppressBy behavior. A terminal update still closes the displaced run.

Paired run 52134170452 passed at c62ba7c1eaf924830ab31dd0aa6cd7a64f6bdbfe. Actions 52134287845 only wrapped the Rust match expression at 3428557da.

| Job | Handoff | Heartbeat task | Displaced run | Winner |
| --- | --- | --- | --- | --- |
| Go 161207786860 | 1 to 2 | 1048581 mutation | 01a2b843-fe2d-75de-a5a6-792613842e61 | 01a2b844-0694-725c-a47b-f7f0654a97fa |
| Go 161207786860 | 2 to 11 | 1048608 mutation | 01a2b844-15ed-7988-967e-958c001caf17 | 01a2b844-1e05-7546-a51b-9bf539933ac2 |
| Rust 161207787146 | 1 to 2 | 1048590 snapshot | accf4311-ff43-4beb-8064-000b45b2b75a | 01a2b844-7360-72fc-951f-d8f884603dc0 |
| Rust 161207787146 | 2 to 11 | 1048608 mutation | 01a2b844-819a-773a-843f-74d6593c0504 | bdfd210a-40d4-444b-a3fc-6e1cc187f923 |

All four receivers persisted Zombie/Running at record 3 with the exact heartbeat. Go sent a mutation from count 1 to the returning Rust receiver. The unacknowledged Rust sender used a full snapshot toward Go. Both cells retained the heartbeat and exact history-service conflict termination. Explicit and omitted-run reads, current row including xmin, and winning CHASM rows and record version stayed unchanged across delayed delivery. The original winning token completed, and both runs were checked again after completion and the first pair after failback. Rust stream disconnects started at teardown after these checks.

This exercises one ordered heartbeat per losing eager run. Missing starts, equal-version ties, out-of-order mutations and a running snapshot into Rust remain unverified here. No application write retries or deadline changes.

CI 52134768139 passed on 3428557da, including check and the default PostgreSQL evaluation.
