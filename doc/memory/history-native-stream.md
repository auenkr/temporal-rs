# Native History replication stream — 2026-12-27

Branch `t3/codex-history-native-stream` from `6e67eeae6`; tested
`acb1dd51b6480657dcbabb0fc22135d54f7c37b4`. Actions `52045755045`,
`namespace-smoke.yml global_restore=true history_case=native_stream`, built
the repository Go server and compared all-Go with only active History Rust.
The global restore setup uses two disposable PostgreSQL clusters, transition
history off, immediate shard writes and single-task batches. No gap relay,
manual ReplicateEventsV2, polling delivery or synthetic acknowledgement.

After the native standby established its reader, the harness stopped the
standby processes and started a shard-1 workflow. It opened HistoryService
StreamWorkflowReplicationMessages directly on verified peer 127.0.0.1:7234
with client cluster 2, server cluster 1, both shard 1. It cancelled without
acknowledging, closed the active shard, then opened another stream. Both
jobs returned the same protobuf task before and after reacquisition within
each job. PostgreSQL reader 8589934593 stayed at 1048576 across epoch 1→2.

| Job | Unacknowledged task replayed | Native persisted next after restart |
| --- | ---: | ---: |
| 160924826753 native-go | 1048582 | 2097152 |
| 160924827160 native-sender (Rust History PID 13499) | 1048581 | 2097152 |

Restarting the Go standby on its existing databases delivered both events
through the native stream. With redirection disabled, active and standby
histories were protobuf-equal. The final reader position is an exclusive
watermark, not necessarily task ID + 1 after a shard range change. This
checks a durable initial acknowledgement across reacquisition and a new
persisted acknowledgement after delivery, not a second crash after delivery.
Single-lane HistoryV2 only; no SyncActivity, tiered lanes or default write
throttling claim. No production changes were needed for this case.

## Go active, default checkpoint timing, two standby restarts

Branch `t3/codex-history-native-standby`, tested
`7c6ed8e2714d3a9945284ab84969f06211f5d44e` with pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Actions `52046874807`
passed on the first dispatch of `namespace-smoke.yml global_restore=true
history_case=native_standby`. No shard update interval overrides (Go defaults:
10 seconds first update, five minutes minimum thereafter). Transition history
was off. Only standby History changed; its Rust PIDs were 13062, 13740, 17803.

Both jobs stopped standby after its initial durable acknowledgement. While
offline, a direct 7234 reader cancelled without acknowledging task 1048582
and received the same task after shard reacquisition (epoch 1→2, persisted
next still 1048576). The first standby restart consumed that backlog natively.
From the post-start history check to observing next=2097152 in PostgreSQL:
4m42.948s all-Go (160928465602), 4m46.200s Rust standby (160928465385).
These are persistence observations, not wire acknowledgement latency.

After that durable acknowledgement both jobs stopped standby, closed the
active shard again and restarted standby. Epoch 3 retained next=2097152
and the same two-event history. A new termination produced exactly three
matching events with redirection disabled. No relay or manual application.
This is graceful restart around a pending task, not a receiver crash between
applying a task and sending its acknowledgement. No SyncActivity coverage.

## Abrupt receiver loss during insert and before source acknowledgement

`t3/codex-history-native-crash` from `bc433ed46`, tested
`9fa7e97317eb04a0022927f4279b934ddb75efba`. Actions `52049204643`
passed `namespace-smoke.yml global_restore=true history_case=native_crash`.
Earlier `52048500754` failed to compile the disposable Go callback; it did
not reach either crash. The Go pin is unchanged. Both jobs use the same
build overlay on the active Go Frontend and a dedicated standby History
process. No harness relay, manual apply, synthetic ack or production edits.

| Standby | Job | Task | SIGKILL during insert | SIGKILL after commit |
| --- | --- | ---: | ---: | ---: |
| Go | 160935980359 | 1048581 | PID 13573 | PID 13666 |
| Rust | 160935980517 | 1048579 | PID 14269 | PID 14383 |

1. An AFTER INSERT trigger on the test workflow acquired a transaction
   advisory lock and slept. After observing the lock, kill standby History,
   terminate the paused PostgreSQL backend and remove the trigger. Neither
   database exposed a committed standby execution. Source next stayed 1048576.
2. Restart only History. The source Frontend observed and dropped the
   receiver's 1048584 acknowledgement before forwarding it to source History.
   Kill History again. Both standby databases now contained one execution
   with next_event_id=3; source next remained 1048576. This simulates lost
   acknowledgement after commit, not a kill before receiver-side send.
3. Release the gate and restart History. Both jobs recorded the same run
   and task ID three times within each job, then persisted next=1048584.
   A subsequent termination yielded one execution at next_event_id=4 and
   protobuf-equal three-event local histories with redirection disabled.

Immediate checkpoint writes and one-task batches isolate these crash cuts
from the default timer comparison above. Coverage is HistoryV2, not DLQ,
SyncActivity, database failure or simultaneous source process loss. Preserve
the independent LEGACY_DLQ_XDC History isolation gate when integrating.
