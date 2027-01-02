# Replication waits through full Worker startup

[Actions 53157361975](https://github.com/auenkr/temporal-rs/actions/runs/53157361975) passed on `d41ab9b4b03a0ebd222154db956753ba7644c13d` from [scoped waits](worker-scoped-waits.md) at `e5b45ace79340e3aaa2ab18fc38af1d5cf22f1a5`. Go pin `6f1263af4e13f70502187053004d4680d582e043`. [Artifact 18409196880](https://github.com/auenkr/temporal-rs/actions/runs/53157361975/artifacts/18409196880) contains live.log, the SDK namespace overlay, service logs, dynamic config and the applied gofmt patch. The temporary trigger was restored at `99d09fa38`.

## Reproduction and scope

Use the worker-global-live job from the tested revision on a disposable runner. The job copies migration_wait_progress_test.go into evals/cmd/evals, builds the pinned Go server with the private Worker SDK namespace overlay and builds temporal-server with worker-batch. The new wait-progress harness mode starts only Go Matching and History alongside each Go Frontend. Each cluster uses four shards and separate PostgreSQL databases. Both Frontends register the other loopback address. A separate Go Worker bootstraps namespace replication on standby with its own private SDK namespace and exits before the first active Worker. The driver disables eager execution and uses a separate workflow queue.

Each active Worker runs as a verified server executable with only the worker service selected. Rust uses TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE and TEMPORAL_WORKER_MIGRATION_WATERMARK_NAMESPACE set to the same random evals-migration- global namespace, per-host placement and counts enabled, and TEMPORAL_WORKER_MIGRATION_WAIT_CLUSTER=standby. No status mock, replication runtime edit, supervisor change or default activation was needed.

## Observations

After all four shards acknowledged, the driver stopped standby and created a separate workflow on shard 1. The minimum came from its persisted replication task identified by run ID. A generous lag allowance isolates the minimum-ID condition while the driver itself generates newer tasks. Both WaitReplication and ShardedWaitReplication ran on default-worker-tq and their respective dedicated queues. Each wave also ran a single-attempt classic timeout control.

| Worker PIDs in order | Frozen acknowledgement | Required task | Acknowledgement after completion |
| --- | ---: | ---: | ---: |
| Rust 28370 → Go 28417 | 1048575 | 1048580 | 1048642 |
| Go 29252 → Rust 29283 | 1048661 | 1048668 | 1048969 |

The driver observed post-start heartbeats with empty details, killed and reaped the sender, verified process disappearance, then started the successor. All four retries per wave heartbeated on attempt two while standby was still offline and the acknowledgement remained below the minimum. Each single-attempt control terminated with heartbeat timeout. After standby restarted, the driver required identical two-event local histories with redirection disabled, a durable reader cursor beyond the task and an acknowledgement at least as high as the minimum. All eight activity histories linked scheduling, attempt two with a prior heartbeat timeout, and a single completion. The final acknowledgement is a post-completion observation, not the exact value seen inside the completing RPC.

This verifies real progress on Go History with both Worker implementations. Rust History under live cross-cluster traffic, tight lag bounds across all shards and graceful in-flight shutdown remain separate. The [earlier simulated matrix](worker-scoped-waits.md) covers cancellation and both History implementations. Scoped WaitHandover and WaitCatchup providers remain unregistered. No namespace handover was performed.
