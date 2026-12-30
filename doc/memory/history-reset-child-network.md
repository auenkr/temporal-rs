# Lost child completion response with History alive

Run history-direct-reapply with only `child_network` enabled. The job starts Rust History and then pinned Go History. Each implementation runs both cases with sender and receiver in the same live process. The original parent survives two resets or is deleted through the public API. No retention timer is involved.

The runner redirects only RecordChildExecutionCompleted through a loopback gRPC relay and records native transfer outcomes by PID, child and task. The relay forwards each call once with upstream retries disabled. On the first upstream success it holds the response while the harness checks SQL for the original transfer task, completed child, parent event 11 with the expected result, next event ID 12, record version 4 and no pending child. It then closes only the sender-facing TCP connection. The relay injects no status. Compare [process loss before response](history-reset-child-response.md) and the child_ack case where the sender already observed success.

## Strict comparison

[Actions job at f456d1e52](https://github.com/auenkr/temporal-rs/actions/runs/52656294621/job/162953442866) passed. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/52656294621/artifacts/18202580563) includes the relay trace and child-net executor observations.

| History | Original parent | PID | Transfer task | Sender ports | Retry to observed cleanup |
|---|---|---:|---:|---|---:|
| Rust | retained | 6314 | 1048594 | 59092 → 59094 | 27.83 s |
| Rust | deleted | 6314 | 1048674 | 59094 → 36068 | 28.84 s |
| Go | retained | 7353 | 2097172 | 51708 → 51722 | 27.81 s |
| Go | deleted | 7353 | 2097265 | 51722 → 44248 | 20.62 s |

Each task produced exactly two sender outcomes. Rust saw Unavailable with a transport error and Go saw Unavailable with EOF. Both naturally retried the identical protobuf on a new connection and received NotFound for the consumed pending child or the deleted original run. The harness issued no duplicate before cleanup. Within the 90-second bound, both task ID and child run disappeared from transfer_tasks. Parent SQL info, state, version and history remained unchanged with one result. Explicit duplicate and stale delivery checks followed cleanup, including unrelated workflow ID reuse for deleted parents.

[Preliminary run](https://github.com/auenkr/temporal-rs/actions/runs/52652449904) passed weaker checks but Go encountered extra connection refusals when the listener was recreated between cases. The strict run kept one listener throughout and rejected extra outcomes and connection refusals.

This tests a single lost response on loopback. Separate hosts, arbitrary packet loss and repeated outages remain untested. Cleanup times are observations from one job. No production changes were needed. Take the net branch diff from 4be1c5b87 to exclude temporary branch activation.
