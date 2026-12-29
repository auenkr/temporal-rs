# Explicit remote restore through normal Worker startup

Base 8043e9e14 includes the local selectors, retention delegation and deployment guards. Manual worker-restore-live.yml path `startup-remote` runs just the scoped Rust owner against two disposable Go clusters. Keep the separate startup-overlap option when combining with 0527ed9c6.

## Scope

With worker-batch and global namespaces enabled, set TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE to a dedicated registered local control name, TEMPORAL_WORKER_RESTORE_EVAL_TARGET to one existing dedicated global namespace and TEMPORAL_WORKER_RESTORE_EVAL_PEER to its exact remote cluster name. The target must be active here and replicated to that peer only. The existing constructor pins the target UUID and restricts remote Admin calls to enabled metadata for that peer. Startup still delegates through build_with_restore with no retention client.

The peer selector cannot enable the Worker alone. Omitting it retains local-only selection. Stock polling, scanner and deployment construction are unchanged.

## Live evidence

[Actions 52610102911](https://github.com/auenkr/temporal-rs/actions/runs/52610102911/job/162797829304) passed TestRestoreTransport in 15.68 seconds on 7338c72b9. Artifact 18183585651 contains the lifecycle and receiver logs and receiver.patch. The Rust build used tracked sources and the Worker received no target ID file or fixture directory. Pinned Go 6f1263af4e13f70502187053004d4680d582e043 ran unmodified Workers. The disposable Go Frontend parks the original Operator job and logs successful refreshes after History returns.

Fourteen launches rejected missing or conflicting selectors, lists, discovery, global target without a peer, malformed peer values, local or unknown peer, replication, batch and system control. The original job remained pending. With the existing per-host eval option, Matching reported both scoped pollers for Rust PID 19362. The valid copy ran refresh and completion on attempt one, processed three executions and skipped zero. Both PostgreSQL stores contained the same execution IDs before restore. Active PID 18985 and standby PID 19019 each recorded one successful refresh per expected namespace, workflow, run and config version. Both Admin reads confirmed restore e5437c50-126c-486a-a594-7bdf0282d1bf completed with a close time and increased version.

This covers a fixed healthy peer and one scoped Rust Worker. It does not verify failure during a remote RPC, failover, automatic remote discovery, stock system queue registration or simultaneous scanner and deployment activation.
