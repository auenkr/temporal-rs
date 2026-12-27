# Standalone activity repair and receiver crash on Go and Rust

Branch `wip/m5-standalone-rx-crash` extends 5992dd036. Dispatch `namespace-smoke.yml` with `global_restore=true` and `history_case=activity_failback_receiver_crash`. The promoted sender and all other peers use Go 6f1263af4e13f70502187053004d4680d582e043. Only the original active History varies. Its process is killed and replaced from the same binary with PostgreSQL kept alive.

Baseline 52112043377 passed Go. Rust stopped at the first terminal replica with `standalone snapshot replacement`, then rejected Go verification as a non-history task. The new receiver accepts full replacement for an existing running eager activity when the current owner supplies a history covering local transitions. It merges local execution fields and removes omitted CHASM paths. An eventless verification for a known run checks local history, releases the lease before requesting missing state via Admin SyncWorkflowState, applies through the same validated path and checks coverage again before acknowledgment. Already covered transitions require no write.

Pair 52113776654 passed, but logs showed two unintended stream interruptions on cancellation. Restricting the started-only guard to initial creation preserved valid CancelRequested updates. Final pair 52114548224 passed at 17147bc04746cbdbae99c779aaf38809ee8a9903. The pre-crash Rust log now shows only the injected stream interruption.

| Observation | Go receiver job 161145029319 | Rust receiver job 161145029106 |
| --- | --- | --- |
| Run | 01a2b7ac-350b-75cc-9977-8c27999b2ce4 | 01a2b7ab-7609-717a-af74-43188d704ed2 |
| Withheld before SendMsg | 1048592 stream 2 | 1048589 stream 1 |
| Verification and repair | stream 5, target 1, mutation from 1 | stream 5, target 1, mutation from 1 |
| Committed task and blocked watermark | 1048594 and 1048595 | 1048591 and 1048592 |
| Receiver PID change | 6776 to 7465 | 6139 to 6825 |
| Same task verified after restart | stream 7 | stream 6 |

Before dropping the first frame, source PostgreSQL held the heartbeat and receiver rows still matched initial state. Both receivers requested and obtained a mutation from transition 1 in version 2. Rust logged repair of transition 2. After the next commit, the relay held the covering acknowledgment, then the test killed and reaped History. The receiver's ordered CHASM rows and db_record_version survived downtime. The replacement Rust process logged coverage of transition 3. Replay left both databases unchanged. After 513 same-stream starts, both cases verified the third heartbeat, completion from base 4, exact outcome and durable state across failback at version 11. Six terminal outcomes and workflow guards passed. No application retries or deadline changes.

This covers eager first-attempt activities with an existing run at verification. Missing initial state, divergent histories, successor runs, non-activity verification and database loss are outside this result. General workflow-wide verification remains unsupported.
