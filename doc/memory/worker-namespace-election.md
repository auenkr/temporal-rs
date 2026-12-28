# Mixed Worker namespace replication election

Actions 52223764718 on 50ddca69 passed both disposable PostgreSQL placements. Pick 2e4140ca after db5322e65, not the branch-only workflow delta 50ddca69. No Worker runtime or shared startup changes. Set NAMESPACE_ELECTION=1 in the disposable ownership fixture. NAMESPACE_CLEANUP_OWNER selects the implementation on standby port 8239 and later the sole source cleanup Worker; it does not force an election result.

Both Go and Rust standby Workers ran simultaneously with global namespaces enabled. The Go standby Frontend reported both members. For key active the nearest clockwise FarmHash point across 100 replicas per member predicted 127.0.0.1:8249. A loopback gRPC relay forwarded calls to the real Go source and attributed each GetNamespaceReplicationMessages peer socket to its local process using ss. The elected process exited gracefully; the already-running survivor at 8239 consumed a second global create without restart.

| Job | Two-member sole poller, polls, persisted ACK | Survivor, polls, persisted ACK | Source cleanup |
|---|---|---|---|
| 161495511118 | Rust PID 24332, 7, 0 | Go PID 24333, 7, 1 | Go |
| 161495511428 | Go PID 24908, 8, 0 | Rust PID 24907, 8, 1 | Rust |

Both creates matched source and standby at failover version 1. With receivers stopped, a third create stayed pending. The real five-minute source cleanup removed the predecessor but retained the ACK boundary and one later row. SQL still reported ACK 1 after shutdown.

Single-poller assertions cover the measured windows after eight seconds of settling, with ring checks before and after, not every instant of membership propagation. Go explicitly allows temporary dual ownership during convergence. This does not test crash recovery, partition behavior or exclusive cleanup leadership.
