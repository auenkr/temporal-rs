# Scoped migration replication waits

Base `94c8509f13cdb20e9b1349963698f2398eb9d80b` is the [verified watermark handoff](worker-watermark-handoff.md). Go pin `6f1263af4e13f70502187053004d4680d582e043` supplies service/worker/migration/activities.go and the sharded wrapper.

## Binding

In an isolated worker-batch read group, TEMPORAL_WORKER_MIGRATION_WAIT_CLUSTER selects the one permitted local History status filter. It requires TEMPORAL_WORKER_MIGRATION_WATERMARK_NAMESPACE equal to the Worker's evals-migration- namespace and an existing counts or lists group. Leaving the cluster unset preserves prior registrations. The filter does not create a remote connection. History status is cluster-wide. The namespace limits dispatch and the request payload, it does not partition the underlying status by namespace.

WaitReplication runs on the classic migration queue and ShardedWaitReplication on the sharded migration queue. Both also run on default-worker-tq in that private namespace. The queue validator expects those copies only with the wait provider. Reject duplicate providers, absent watermark groups, mismatched namespaces and unapproved filters before reading History.

The provider reuses the existing system/preemptable read and readiness logic. Like Go it checks the shard count and remote progress, polls again after a one-second wait and records a heartbeat with no checkpoint payload. The scoped handler translates cancellation into the SDK cancellation result so a requested cancellation can issue RespondActivityTaskCanceled. After a crash the successor must read status again. It cannot recover a previous acknowledgement from empty heartbeat details.

## Test boundary

The focused worker-wait-heartbeat Actions job builds the server with worker-batch. The Go probe registers pinned activity methods and the Rust probe selects the three queues from the validated Global composition. Both verify a disposable namespace ID and nonce through loopback Frontend. Only the status dependency is simulated in process. A separate driver queue schedules real activities through Go Matching with eager delivery disabled. The job swaps Go and Rust History between fresh databases. No real replication, handover workflow, namespace mutation by a migration provider, shared polling or simultaneous owners are involved.

The successful cases hold acknowledgement 7 below maximum 10 until a post-start heartbeat is visible through Describe and a SELECT-only PostgreSQL reader. The driver then releases acknowledgement 10 and compares the event links and normalized traces. Timeout stalls the next read after a heartbeat. Cancellation keeps returning lag until the SDK sees the request. Handoff kills and reaps the first process after a persisted heartbeat, starts the other implementation and checks for attempt two, a prior heartbeat timeout, the new identity, exactly one completion and an empty activity row. These probes exercise the scoped queue builder and transport. They do not start the full server through the new environment option.

## Verified evidence

[Actions 53155207919](https://github.com/auenkr/temporal-rs/actions/runs/53155207919) passed on `5204f2e93e50ea0063fce42a69203c034044dc27`. [Artifact 18408074607](https://github.com/auenkr/temporal-rs/actions/runs/53155207919/artifacts/18408074607) contains both live logs, traces, pin, unit results and the runner formatting patch applied here. The temporary branch trigger was restored at `d4f138f82`. To reproduce, use the build and selection from the tested revision in the isolated manual heartbeat workflow.

Five focused tests passed and two live tests were ignored by the unit selection. The driver explicitly ran the heartbeat transport probe. All 16 successful progress workflows matched across four routes, two Worker implementations and two History implementations. Both databases ended with zero activity, replication task and replication DLQ rows. Twelve additional workflows passed across both History implementations. Each ran Go classic and Rust sharded senders on dedicated queues for heartbeat timeout and cancellation on attempt one, then Go → Rust classic and Rust → Go sharded recovery on attempt two. The opposite direction for each individual route and failure cases on default queues remain untested. Scoped WaitHandover and WaitCatchup registration remain separate work.
