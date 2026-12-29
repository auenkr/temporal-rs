# Scoped Worker provider inventory

Source audit on 5d028be0a over 290c201f1, compared with Go 6f1263af4e13f70502187053004d4680d582e043. This updates the four families in [the older inventory](system-worker-inventory.md) for this branch. Counts describe workflow types, not readiness. Keep the stock namespace closed. A process that advertises health can still lack a provider for a task on a shared queue.

## Migration

* Go service/worker/migration/fx.go supplies six default workflow types and three sharded workflow types. The 13 classic and 15 sharded activities each have a dedicated and a default route. [Registration comparison](worker-global-registration.md) checks the final 72 rows including DLQ. Full Rust Bindings::new uses injected providers. The server's full registration path still uses a feature-gated fixture. A scoped read binding deliberately omits all nine workflow types.
* The first reachable gap was namespace metadata. Classic and sharded metadata use the local registry and configured shard count. Previously reachable through the mock fixture, these can now accompany the scoped count/list providers without mock callbacks. All three reads are restricted to the activity namespace. No target registration or external cluster client is needed.
* Next bind ShardedDescribeTargetCluster through a scoped, read-only cluster metadata view. Exercise absent, disabled and invalid-shard registrations with no remote client. Keep GetMaxReplicationTaskIDs, WaitReplication, WaitHandover and WaitCatchup separate until the History clients, per-target authorization, cancellation and heartbeat recovery are wired into the same group. Individual provider probes do not supply that composition.
* UpdateNamespaceState, UpdateActiveCluster, GenerateReplicationTasks, SeedReplicationQueueWithUserDataEntries, VerifyReplicationTasks, EmitNamespaceMigrationWorkflowLifecycle and ShardedReplicateBatch need their real dependencies, bounded retries and recovery of partial progress. Do not treat reflected method names as implementations. Before any shared polling, prove provider availability on both dedicated queues and on the default compatibility copies.

## Namespace deletion and restore

The deletion family includes the parent, reclaim and execution-deletion workflows. The [isolated family comparison](worker-delete-family-guard.md) supplied mock dependencies. Global's metadata wiring already contains lookup, cache interval, protected namespace and Nexus validation, generated names, mark and rename callbacks. Some of these can write. Local visibility counts and separate page/ensure experiments do not make the entire family executable. The stock path needs consistent namespace ID and tombstone fencing, durable pagination and deletion retries, final visibility verification and cleanup. This branch does not wire the three workflows or the dedicated deletion activity queue into Global.

The single restore workflow and its RefreshExecutions and CompleteRestore activities require explicit RestoreActivities injection and an evals-restore- namespace. Normal build passes None. Preserve namespace/version and store checks through refresh checkpoints, retries, final state transition and conflict handling. See [restore dispatch](worker-restore-dispatch.md). The parent harness owner is handling restore separately.

## Scanners

Seven workflow slots have scoped counterparts. The task-queue scavenger is gated to disposable SQL. History uses a separate inventory. Execution scanning supplies key inventory without a History or Admin repair client. Build-ID scanning is a dry run without Matching writes. The three schedule-invariant scans cover overdue actions, stuck open and unknown state. Registration and detection do not prove safe repair. Compare Go's enabled scan and repair policies individually, establish ownership and restart checkpoints, then test conflicts with concurrently changed tasks, histories, builds and schedules. Preserve the read-only and disposable target checks in services/worker.

## Deployment

The two deployment workflow types belong to the per-namespace group. Components::new leaves deployment disabled. The [isolated start probes](worker-deployment-components.md) require mock starts and a guarded queue. Go workerdeployment/activities.go and version_activities.go also depend on version synchronization, unversioned ramp updates, Matching task queue and user-data propagation, poller discovery, visibility drainage, version deletion and controller-instance operations. Real History starts, request deduplication, durable updates and continuation, eviction and rollback need end-to-end proof. Adding these to the global default registry would route them incorrectly.

## Release boundary

Keep scanner, deployment and deletion activation separate from read-only migration. Validate complete queue groups before polling, propagate failed starts through service health, and demonstrate mixed-owner recovery with persistent data before enabling stock startup. The selected scope does not include remote replication, handover, controller writes, repair or deletion.
