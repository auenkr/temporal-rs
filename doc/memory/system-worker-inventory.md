# System Worker registration audit, 2026-12-31

**No default production Worker replacement.** Of 28 Go workflow names, 4 have scoped Rust service registration, 21 have eval-only service registration and 3 lack service registration. All three missing names have offline implementations. The 21 eval names include nine behind a mock migration provider. These counts describe reachable wiring across configurations, not a single runnable registry or a migration percentage.

## Revisions and counting rule

Source audit of [main c538e28b6](https://github.com/auenkr/temporal-rs/tree/c538e28b6d87e31c846f44baf5d1672d462e477e) and [verified branch d784fc3d0](https://github.com/auenkr/temporal-rs/tree/d784fc3d07429390d46ebcf162d375ffffb90f80). Both pin Go at `6f1263af4e13f70502187053004d4680d582e043`. Identical Git objects cover the Rust Worker crate (`115f6f2f2`), server Worker entry point (`54e13f604`) and its provider directory (`1589eb238`). The branch adds experiments and evidence outside those paths. No new CI was run for this audit. The [December 28 snapshot](https://github.com/auenkr/temporal-rs/blob/2afbfc99e/doc/memory/system-worker-inventory.md) grouped some eval paths with scoped registrations. Its estimate and 8/28 figure are historical.

Count the explicit SDK RegisterWorkflowWithOptions calls in go/service/worker, excluding tests, mocks and replayers. The two RegisterWorkflow calls in worker.go dispatch to components. Count both batch aliases separately. Collapsing that pair gives 27 slots. Exclude activities, queue consumers, SDK adapters and CHASM outside this tree. Go paths below are relative to that directory. Rust paths are relative to [temporal-worker/src](../../rust/crates/temporal-worker/src) unless prefixed by S for [temporal-server/src/services/worker](../../rust/crates/temporal-server/src/services/worker).

[Server startup](../../rust/crates/temporal-server/src/services/worker.rs) requires the worker-batch feature and an explicit selector. Production means ordinary Go-equivalent service startup, with zero names here. Scoped means TEMPORAL_WORKER_BATCH_NAMESPACE selects one non-system namespace without an eval provider. Eval means the server requires an isolated namespace, fixture or special eval selector. Missing means no server workflow binding. TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE requires a distinct evals- namespace even for real RPC handlers. Namespace replication alone registers none of the 28.

## Workflow map

| Go registration site | Exact workflow name | Rust status | Binding and dependency |
|---|---|---|---|
| scheduler/fx.go | temporal-sys-scheduler-workflow | Scoped | components.rs register_scheduler, Frontend, History migration target and dynamic limits |
| dummy/fx.go | temporal-sys-dummy-workflow | Scoped | components.rs dummy::register on the per-namespace queue |
| batcher/fx.go | temporal-sys-batch-workflow | Scoped | components.rs register_batcher, legacy alias for the activity path |
| batcher/fx.go | temporal-sys-batch-workflow-protobuf | Scoped | Same batcher, Frontend, Admin, History and rate limits |
| workerdeployment/fx.go | temporal-sys-worker-deployment-workflow | Eval | components.rs Registration, routing, controller status and Matching sync |
| workerdeployment/fx.go | temporal-sys-worker-deployment-version-workflow | Eval | Same provider, version lifecycle and separate poller checks for deletion |
| dlq/workflow.go | temporal-sys-dlq-workflow | Eval | global.rs default queue and separate DLQ activities, History and cluster Admin |
| parentclosepolicy/processor.go | temporal-sys-parent-close-policy-workflow | Eval | global.rs parent_registration, enabled dedicated queue, History and remote Frontend forwarding |
| scanner/scanner.go | temporal-sys-tq-scanner-workflow | Eval | global.rs scanner, S/scanner_target.rs disposable SQL guard, real task-store deletes |
| scanner/scanner.go | temporal-sys-history-scanner-workflow | Eval | scanner/history.rs branch inventory, retention verification needs separate dependencies |
| scanner/scanner.go | temporal-sys-executions-scanner-workflow | Eval | S/executions_scan.rs explicit SQL keys, dry run without repair clients |
| scanner/scanner.go | build-id-scavenger | Eval | S/build_id_scan.rs visibility counts, dry run without Matching writes |
| scanner/scanner.go | schedule-invariants-overdue-next-action-time-scanner | Eval | S/schedule_invariants.rs overdue read-only visibility check |
| scanner/scanner.go | schedule-invariants-stuck-open-scanner | Eval | Same provider, stuck-open selector |
| scanner/scanner.go | schedule-invariants-unknown-state-scanner | Eval | Same provider, unknown-state selector |
| migration/fx.go | catchup | Eval | global/migration.rs register_catchup, fixture lag reader |
| migration/fx.go | force-replication | Eval | migration/classic.rs register, default workflow and dedicated activities |
| migration/fx.go | force-replication-v2 | Eval | migration/classic.rs register_v2, same provider restriction |
| migration/fx.go | namespace-handover | Eval | migration/handover.rs register, classic activity dependencies |
| migration/fx.go | namespace-handover-v2 | Eval | Same registration loop, version-specific handover |
| migration/fx.go | force-task-queue-user-data-replication | Eval | migration/user_data.rs register_classic, task queue replication |
| migration/fx.go | force-replication-sharded | Eval | migration/sharded/parent.rs parent, dedicated sharded queue |
| migration/fx.go | force-replication-sharded-worker | Eval | migration/sharded.rs worker, prefixed activities including ReplicateBatch |
| migration/fx.go | force-task-queue-user-data-replication-sharded | Eval | migration/user_data.rs register_sharded, dedicated queue |
| deletenamespace/fx.go | temporal-sys-delete-namespace-workflow | Missing | delete_namespace/guarded.rs private parent, metadata activities alone cannot start it |
| deletenamespace/fx.go | temporal-sys-reclaim-namespace-resources-workflow | Missing | Offline reclamation child, visibility and final deletion dependencies |
| deletenamespace/fx.go | temporal-sys-delete-executions-workflow | Missing | Offline execution child, paging and dedicated deletion activity required |
| restorenamespace/fx.go | temporal-sys-restore-namespace | Eval | S/restore_visibility.rs target selection, visibility, History and optional peer discovery |

## Production priorities and evidence

1. **Close the shared per-namespace queue first.** Go can dispatch all six names to the same queue. The four scoped handlers cannot substitute for the two deployment readers. TEMPORAL_WORKER_DEPLOYMENT_REGISTRATION_EVAL must equal the batch namespace and pass the evals-deployment- guard. components.rs currently requires revision 2, maximum 100 versions and demotion signals off. TEMPORAL_WORKER_DEPLOYMENT_DELETE_EVAL adds separate poller checks. Replace the single-namespace binding with per-namespace clients and configuration, cover nondefault routing, version drainage, controller and deletion dependencies, then test mixed ownership, restart and rollback before lifting the guard. [Provider evidence](worker-deployment-provider.md) and [public deletion](worker-deployment-public-delete.md) cover selected paths independently.
2. **Preserve replay and exact counts during rollout.** Unchanged Workers rejected child-based parent histories with TMPRL1100 in [52932742946](https://github.com/auenkr/temporal-rs/actions/runs/52932742946). On the branch, [52937427553](https://github.com/auenkr/temporal-rs/actions/runs/52937427553) used disposable admission changes on both Frontends. [52942107022](https://github.com/auenkr/temporal-rs/actions/runs/52942107022) proved Rust system Worker registration, retention of a pin through Go Frontend rollback, denial at the active concurrency limit, compatible drain and fresh unpinned completion at 2/2. Go SDK pollers executed the prototype. Neither production Frontend selects this pin. Keep compatible readers until drain and retain the [strict 10/11 regression](worker-batch-count-parity.md). Explicit pairs do not establish query attribution or partial progress.
3. **Complete the default global queue before shared polling.** The live migration counts, lists and metadata paths return read-only activity queues before workflow registration. All nine workflow bindings require eval-migration-catchup plus TEMPORAL_WORKER_MIGRATION_MOCK through S/migration_fixture.rs. Replace both probe providers with real source and target clients, shard replication, task queue data writes, verification, handover and restart checkpoints. [Catchup takeover](worker-migration-catchup-cross.md) covers one slice. For deletion, global/deletion.rs exposes metadata activities while [OfflineFamily](worker-delete-family-guard.md) owns a private mock registry. Bind the entire parent and child chain only with protected-name and Nexus checks, safe rename, resumable execution deletion and final cleanup. Restore needs durable target discovery and replica coverage beyond its evals-restore- allowlist. [Peer takeover](worker-restore-peer-midtakeover.md) exercised specific failure windows.
4. **Qualify dedicated queues and lifecycle separately.** Verify DLQ and parent-close forwarding, caller identity, retries and mixed peers. For scanners, global/scanners.rs binds handlers independently of startup. Preserve store guards until ownership, schedules, backend coverage, mutation safety and partial failure recovery are verified. A namespace boundary cannot contain task-store deletes. [SQL handoff](worker-sql-scanner-handoff.md) and [execution inventory](system-worker-executions-scanner.md) have different side effects. Validate all-member namespace replication, membership changes, per-host placement, shutdown and observability before broad activation. Queue consumers and repair providers are additional work outside the count.
