# Admin lifecycle positive paths

From `6581338df`, `t3/codex-admin-positive` passed Actions `52005356210` at `29172cba5e4624223f61d720383039988c7c80c4`. Dispatch `namespace-smoke.yml` with `global_restore=true remote_namespace=true` on disposable PostgreSQL databases. `admin-trace` recorded 57 identical Admin method/status observations per production phase (Go → Rust → Go), with listener proofs on 127.0.0.1:7233 and Go peers unchanged. The separate local fixture recorded 139 per side. Combined coverage on this branch: 50/52 paired, 33 OK, 17 error-only, two cluster-management methods outside the selector.

Each production phase creates a fresh local namespace. `admin_lifecycle.go` checks:

- CloseNamespaceRestore: soft-delete and restore, read the running ID from persistence, close it as completed, then verify ID, state, close time and increased config version. The worker may also submit the same idempotent completion; this is not a race ownership test.
- AddSearchAttributes: add a Keyword and verify its persisted namespace alias.
- MigrateSchedule: create a paused workflow-backed schedule, request CHASM migration and verify the signal and caller identity in scheduler history. This proves dispatch, not final migration completion.
- StartAdminBatchOperation: target one real workflow run with refresh tasks, check the returned namespaced job ID and describe the protobuf batch workflow in temporal-system. This proves start, not batch completion.

Go baseline `52004492495` failed at CreateSchedule: the CHASM collision sentinel needs state-based replication. Keep the stream fixture's default `history.enableTransitionHistory=false` but override it to true on `admin-lifecycle-go`, `admin-lifecycle-rust` and `admin-lifecycle-go-return`. Disable CHASM scheduler creation for this remote fixture to start with a V1 schedule. No production discrepancy was observed.
