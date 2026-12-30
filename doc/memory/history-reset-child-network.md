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

## Distinguish sender results from delivered RPCs

[Combined job 162962288196](https://github.com/auenkr/temporal-rs/actions/runs/52658976895/job/162962288196) at 1d931e61d failed the sender cardinality check. [Artifact 18203672443](https://github.com/auenkr/temporal-rs/actions/runs/52658976895/artifacts/18203672443) retains the trace. Rust PID 12972, deleted parent, child b08b8adc-1939-45d7-81e7-a47173d3d7b4, task 1048711 had two delivered calls. Port 38786 received upstream OK, the relay cut the socket after the SQL proof, and port 60060 received upstream NotFound. The sender logged three results in order:

1. Unavailable, transport error
2. Unavailable, operation was canceled
3. NotFound, missing original run

The native hook logs each executor call result. The relay counts requests reaching its handler. The extra sender result did not correspond to a third handler invocation. These records do not identify the precise transport cancellation site. The original combined run remains failed and did not finish the Go cases.

The follow-up permits exactly that optional middle result for Rust. It requires the initial Rust transport error or Go EOF and the corresponding typed terminal NotFound. Connection refusal, reordered results, repeated cancellations, extra successes and mixed sender formats fail. The relay independently requires two protobuf-identical deliveries on distinct connections, upstream OK then NotFound. The SQL task, durable parent and cleanup checks remain unchanged. The trace now prints both calls and senderResults.

[Focused job 162969215982](https://github.com/auenkr/temporal-rs/actions/runs/52661046873/job/162969215982) at 5e21f7ca2 passed the three positive and eleven negative sender sequences, live comparison and formatting. [Artifact 18204013633](https://github.com/auenkr/temporal-rs/actions/runs/52661046873/artifacts/18204013633) records Rust tasks 1048602 and 1048666 and Go tasks 2097172 and 2097173, retained then deleted. Each saw exactly two relay deliveries, two sender results, parent event 11 at version 4 before the cut, one durable result after cleanup and successful duplicate checks. Verification followed retry by approximately 27.8, 1.1, 31.9 and 12.4 seconds. The optional third sender result was exercised by the focused test and observed in the failed combined run. It did not recur live here.
