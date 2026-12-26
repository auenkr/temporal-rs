# Admin lifecycle positive paths

## Terminal outcomes across production Frontend swaps

Follow-up `t3/codex-admin-terminal` passed Actions `52006406169` at `fe0fb16e60a698bc2b54a82829884b22baff1e56` with the same `global_restore=true remote_namespace=true` selector. The original branch stays at `a37497876`. All three production phases had 60 matched Admin calls. Only Frontend changed; real Go Worker, History and Matching continued serving the disposable clusters.

- MigrateSchedule: after the signal, the legacy scheduler workflow completed. DescribeSchedule still returned the paused schedule, its namespace-specific notes, hourly interval, workflow ID/type and queue. Rust read Go's migrated schedule and returning Go read Rust's.
- StartAdminBatchOperation: the system workflow completed with `batch_operation_stats` showing one success and zero failures. The target run's persisted task-generation shard clock advanced `1048587 → 1048593` (Go), `1048632 → 1048638` (Rust), `1048762 → 1048768` (returning Go). These are observations, not fixed deltas. Each replacement rechecked the prior job's memo and exact post-refresh database clock using the original run ID.
- Go's scheduler activity checks `history.enableCHASMSchedulerMigration` independently of the Admin signal. Enable it with automatic rollout at zero. Disable `history.enableCHASMSchedulerSentinels` in the disposable remote fixture: a newly created V1 schedule's CHASM reservation can otherwise block migration until expiry. Keep the namespace-specific transition-history overrides. These settings are fixture-only; no production changes. This does not test sentinel expiry, migration with in-flight backfills, or delivery of regenerated tasks to a user worker.

## Original dispatch coverage

From `6581338df`, `t3/codex-admin-positive` passed Actions `52005356210` at `29172cba5e4624223f61d720383039988c7c80c4`. Dispatch `namespace-smoke.yml` with `global_restore=true remote_namespace=true` on disposable PostgreSQL databases. `admin-trace` recorded 57 identical Admin method/status observations per production phase (Go → Rust → Go), with listener proofs on 127.0.0.1:7233 and Go peers unchanged. The separate local fixture recorded 139 per side. Combined coverage on this branch: 50/52 paired, 33 OK, 17 error-only, two cluster-management methods outside the selector.

Each production phase creates a fresh local namespace. `admin_lifecycle.go` checks:

- CloseNamespaceRestore: soft-delete and restore, read the running ID from persistence, close it as completed, then verify ID, state, close time and increased config version. The worker may also submit the same idempotent completion; this is not a race ownership test.
- AddSearchAttributes: add a Keyword and verify its persisted namespace alias.
- MigrateSchedule: create a paused workflow-backed schedule, request CHASM migration and verify the signal and caller identity in scheduler history. This proves dispatch, not final migration completion.
- StartAdminBatchOperation: target one real workflow run with refresh tasks, check the returned namespaced job ID and describe the protobuf batch workflow in temporal-system. This proves start, not batch completion.

Go baseline `52004492495` failed at CreateSchedule: the CHASM collision sentinel needs state-based replication. Keep the stream fixture's default `history.enableTransitionHistory=false` but override it to true on `admin-lifecycle-go`, `admin-lifecycle-rust` and `admin-lifecycle-go-return`. Disable CHASM scheduler creation for this remote fixture to start with a V1 schedule. No production discrepancy was observed.
