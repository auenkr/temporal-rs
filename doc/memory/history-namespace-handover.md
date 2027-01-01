# History namespace handover markers

[Focused Actions comparison](https://github.com/auenkr/temporal-rs/actions/runs/53161392086)
passed at `b1224059db977abc2662bdb1a045edf6e6660067` with Go
`6f1263af4e13f70502187053004d4680d582e043`. Run History namespace handover
manually to repeat the isolated four-shard PostgreSQL case.

Go registers the namespace callback in history_engine.go before serving
writes. Rust already had a tracker, a write guard, queue notification,
resolution of pending IDs after acquisition, and GetReplicationStatus
serialization. The production queue callback only rescheduled tasks.
It now also calls update_handover_namespace on global-enabled clusters,
including deletions. The registry replays cached namespaces on registration.
A weak reference avoids keeping a shard alive through its registry.
Queue shutdown unregisters the callback.

The marker is local to each active shard. The namespace replication state
survives process replacement. A new owner derives its own watermark from
the acquired task range, so persisting and replaying an old numeric marker
would be wrong. Pending MaxInt64 cannot satisfy readiness. Worker WaitHandover
requires the namespace by name on every local shard and remote acked task ID
at least the marker. The eval also decodes each active shard's persisted
replication queue reader for standby cluster ID 2. Its next unread position
must be strictly greater than the marker.

| Active / standby History | Active handover task IDs | Durable next |
| --- | --- | --- |
| Go / Go, initial publication | 1048575 on 1–3, 1048586 on 4 | 1048576 on 1–3, 1048587 on 4 |
| Rust / Go after active replacement | 2097151 on all | 2097152 on all |
| Rust / Rust after standby replacement and again after clear and re-entry | 2097151 on all | 2097152 on all |
| Go / Rust after active replacement | 3145727 on all | 3145728 on all |
| Go / Go after standby replacement | 3145727 on all | 3145728 on all |

Every observed covering ACK equaled its marker. Both History processes
started as Go. Each replacement waited for process exit before starting
the next binary. Go frontends stayed up. The standby never exposed a marker
in the samples. Returning to Normal cleared all four active markers with
Rust and again with Go. Removal follows namespace refresh, without a timer
or automatic expiry on ACK. The unchanged marker after a standby-only swap
proves retained coverage, not a fresh ACK from that process. Each active
replacement exercised a new, higher watermark.

This covers History RPC behavior only. No Worker registration, live migration
workflow, unequal shard mapping, concurrent ownership or namespace deletion
was exercised. No replication stream retry or ordered replay code changed.
