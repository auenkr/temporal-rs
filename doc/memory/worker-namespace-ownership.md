# Worker process handoff and source cleanup

Actions 52220973862 at 5df628e91 passed both isolated PostgreSQL 17.5 lanes, pinned Go 6f1263af4e13f70502187053004d4680d582e043. Each lane used two global-enabled clusters with Go Frontend, History and Matching, separate Worker processes, and the Rust worker-batch binary with TEMPORAL_WORKER_NAMESPACE_REPLICATION=true.

| Job | Standby Workers in order (PID, durable ACK after stop) | Only active Worker during cleanup | Cleanup observed after launch |
|---|---|---|---|
| 161486564651 | Rust (25041, 0) → Go (25111, 1) | Go 25163 | 301.18 s |
| 161486565072 | Go (25185, 0) → Rust (25235, 1) | Rust 25304 | 301.13 s |

Each registration occurred without a receiving Worker. Standby returned NotFound before startup, then matched the active global namespace at failover version 1. Normalized records matched across implementations. The source queue metadata retained ACK 0 across the gap before replacement, advanced to 1 after replacement, and remained 1 after cleanup and shutdown. With the standby Worker stopped, a third create remained pending. SQL showed a predecessor, the boundary and one later row before source startup; after the real five-minute timer only the boundary and pending row remained. Observation times include polling and are not exact timer latencies.

This verifies sequential process handoff and source-side cleanup, not concurrent ring elections, crashes, or exclusive cleanup leadership. No further runtime fix or shared startup change was needed. M7: pick db5322e65 after the cleanup pair 5612901ce and a5dac28a1. Skip branch-only workflow 5df628e91. The opt-in namespace-replication path requires NAMESPACE_CLEANUP_OWNER=go or rust, NAMESPACE_DLQ_DISPOSABLE=1 and the disposable Actions loopback PostgreSQL fixture. The default scenario is unchanged.
