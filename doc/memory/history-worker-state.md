# Durable worker group heartbeats on History

From frozen `be268a7e48f8b97e3e7d29d2349ab32c196828c2`, take `87333c796` then `b2462c45c` together on `wip/m6-worker-state`. Go is pinned at `6f1263af4e13f70502187053004d4680d582e043`. Merge the additional WorkerServiceServer route with any sibling service additions in temporal-server/src/services/history.rs. Preserve the existing CHASM timer branches in engine/concurrency.rs. Neither main nor the frozen candidate moved.

History now serves `temporal.server.chasm.lib.worker.proto.v1.WorkerService/RecordHeartbeat`. The current pointer lock and run lock serialize updates to the worker.group root under the namespace and grouping key. A heartbeat replaces the singleton worker.expiry deadline using worker.minHeartbeatTimeout (default two minutes). A stale timer cannot close a renewed lease. Expiry marks the group inactive and execution completed, schedules retention using worker.groupRetention and the namespace minimum or fallback, and permits the next heartbeat to replace the current pointer with a fresh run. Pinned Go chasm/lib/worker/{worker,statemachine,executors}.go tracks group liveness only. It does not maintain activity bindings or deduplicate identical sends.

## Actions

Run `52226333314` passed both directions on `b2462c45c5f19fedfeacb8f1016da922e4611777`. The dedicated history_worker_state fixture checks the direct peer 127.0.0.1:7234, executable inodes, replacement PID and stable Go peers. It independently decodes PostgreSQL current_chasm_executions and chasm_node_maps with pinned Go protobufs. It requires one active expiry task, a 35-second configured lease, stable current run through takeover, renewed deadline, independence of a second key, survival beyond the first deadline, inactive state with no logical expiry task, and a new active run on reuse.

| History | Job | Artifact | Renewed run → next run |
| --- | --- | --- | --- |
| Go → Rust | 161503701310 | 18022617346 | 01a2bb046e1a7688ae0bc70fdb226410 → 05f98f473a804c26903a69eaf31edf17 |
| Rust → Go | 161503700904 | 18021883595 | 071025489b19402a86b581252f352246 → 01a2bb026d8b72debe9ef82dcd7b90ea |

Initial run `52225448650` compiled both binaries but stopped on Rust formatting before live tests. The second commit applied that change and added independent-group checks. Automatic readiness `52225448580` on `87333c796` passed both readiness and both standby jobs, with bootstrap-pair skipped. No broader CI claim.

This is a separate CHASM service outside the 79 HistoryService RPCs. It does not change the Rust Frontend's unsupported worker client wiring, or prove public heartbeat routing, failover across clusters, concurrent send races, or physical deletion after retention. The fixture uses a local namespace and enabled transition history. Go identities differ from Rust-generated UUIDs, so compare same-run preservation and fresh-run replacement within each case.
