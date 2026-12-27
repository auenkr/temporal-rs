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
