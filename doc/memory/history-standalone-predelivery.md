# Standalone heartbeat loss before delivery and Go receiver crash

`wip/m5-standalone-predelivery` extends a59111976. Dispatch `namespace-smoke.yml` with `global_restore=true` and `history_case=activity_failback_predelivery`. Paired Actions 52110696235 passed first try at aaa96613453aeaf997d989d8dc2e893a9ac4ef97. Go is pinned to 6f1263af4e13f70502187053004d4680d582e043. Only the promoted version 2 sender History varies. The receiving Go History runs separately from Matching, Worker and Frontend in both jobs.

| Observed event | Go sender job 161132777387 | Rust sender job 161132777046 |
| --- | --- | --- |
| Activity run | 01a2b790-4260-7865-a092-6838dc89ab7a | 7a903476-2c5d-464f-869b-0ccdde23cef3 |
| Withheld mutation from 1 | task 1048587 stream 6 | task 1048592 stream 5 |
| Same task on stream 9 | verify | snapshot |
| Mutation from 2, blocked acknowledgment | 1048589, watermark 1048590 | 1048594, watermark 1048595 |
| Go History PID before and after kill | 23174 to 23841 | 24025 to 24780 |
| Same task after crash | verify on stream 12 | snapshot on stream 10 |
| After 513 same-stream starts | 1050643 from 3 | 1049622 snapshot |
| Completion | 1050647 from 4 | 1049624 from 4 |

The relay stopped the first heartbeat before downstream SendMsg. The source PostgreSQL heartbeat matched the wire while the receiver's ordered CHASM rows and db_record_version still matched the initial state. The relay then broke the stream without delivering that frame. After recovery both databases contained the exact heartbeat data and transition before the next write. The Go verification task was observed directly. The test does not trace the receiver's subsequent repair RPCs.

On the second heartbeat the relay held the covering acknowledgment before forwarding it. Both databases already contained the update. The harness killed and reaped Go History, checked the durable receiver state while down, then launched the replacement against the same database. Redelivery changed neither database's rows or record version. Both cells reported three heartbeats and the exact result across failback to version 11. The six prior terminal outcomes also passed. No application writes were retried and no deadlines changed.

The faults are sequential in one execution with a durable convergence check between them. This tests a process crash with surviving PostgreSQL, not a database crash, simultaneous loss of both peers or Rust receiver restart. The different replay artifacts recovered correctly and required no production change.
