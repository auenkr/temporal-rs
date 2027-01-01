# Scoped handover and catch-up waits with Rust History

[Actions 53159320833](https://github.com/auenkr/temporal-rs/actions/runs/53159320833) passed on `f179f64298e4edb93141cf798fbb42e60a8a5bca` over [the two-cluster comparison](worker-wait-progress.md) at `b7510f05bd7d9cb78555eb54ac2280b8d8a87be8`. [Artifact 18409363360](https://github.com/auenkr/temporal-rs/actions/runs/53159320833/artifacts/18409363360) contains the service logs, comparison JSON, live.log, pin and runner formatting patch applied here. The branch trigger was restored at `a22752644`. For reproduction use the tested worker-global-live job with EVALS_WAIT_RUST_HISTORY=active and disposable global_active, global_standby and global_replica databases and their visibility stores.

## Binding and contract

The scoped worker-batch group still requires an isolated evals-migration- namespace, reads and matching watermark scope. TEMPORAL_WORKER_MIGRATION_WAIT_CLUSTER=standby now also binds WaitHandover and ShardedWaitHandover. TEMPORAL_WORKER_MIGRATION_CATCHUP_TARGET=replica opts into WaitCatchup and ShardedWaitCatchup with a distinct authorized reference cluster. All four use their respective dedicated queues plus default-worker-tq in that namespace. Neither option is enabled by default.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` service/worker/migration/activities.go uses namespace API priority for these reads. Handover checks the highest acknowledgement report per shard, retaining the first tie. Every distinct shard needs a namespace marker and acknowledgement through that marker. Missing markers keep the activity waiting. [The handover oracle](worker-wait-handover.md) compared 56 rows through the scoped Rust queues and pinned Go methods byte for byte. Three Rust handover tests passed.

Catch-up describes the namespace and snapshots target acknowledgements once per attempt. An omitted target resolves to the active cluster and must still match the configured reference. A shard with no recorded target threshold is ready. Missing catch-up cluster progress is a non-retryable application error. Otherwise the acknowledgement must reach the target or the current maximum. Both waits heartbeat with empty details while lagging. The scoped handlers report requested cancellation through the SDK.

## Native progress

One Rust History server on active (PID 32960) served both waves with Go Frontend and Matching. The two Go peers had separate PostgreSQL stores. Workers for namespace bootstrap ran sequentially and exited before the comparison. Only the Go system Worker SDK namespace was redirected by the overlay. The reference cluster continued replicating while standby was down. The driver checked the reference history and its acknowledgement before starting each wave. The minimum below identifies the real shard-one task. Catch-up independently samples the reference on each attempt.

| Worker processes | Standby held at | Task | Reference before dispatch | Standby observed after catch-up |
| --- | ---: | ---: | ---: | ---: |
| Rust 33266 → Go 33379 | 1048575 | 1048581 | 1048583 | 1048723–1048786 |
| Go 33963 → Rust 34078 | 1048786 | 1048805 | 1048807 | 1049027–1049058 |

After post-start heartbeats the driver killed and reaped each sender before launching the next owner. All 24 retried activities heartbeated again on attempt two while standby remained offline. Eight handover waits with no marker then produced linked cancellation events. Two additional single-attempt classic catch-up controls terminated with heartbeat timeout. On reconnect both waves required a durable reader cursor beyond the task and protobuf-equal local histories with redirection disabled. Sixteen replication and catch-up waits completed with linked events and a prior heartbeat timeout. Post-completion samples do not identify the precise acknowledgement at the completing RPC.

No History change was needed. Live handover success still depends on History publishing namespace handover markers on every shard. This run exercised positive marker behavior in the isolated oracle and avoided changing a live namespace's ownership. Rust History as standby was not exercised here. Scoped namespace state and active-cluster updates, task generation and verification, lifecycle emission and full migration workflow registration remain separate work.
