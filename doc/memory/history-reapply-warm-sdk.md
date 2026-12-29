# Warm update acceptance and the first workflow task

Use `update_delivery=true` alone on History direct ReapplyEvents. The
controls use the same SDK handler and independent run IDs on each owner.
The [delivery comparison](history-reapply-update-delivery.md) still records
the disabled transition history divergence. These controls enable transition
history and leave all missing-update and callback assertions in place.

## Why admission matters

Pinned Go `6f1263af4e13f70502187053004d4680d582e043`, under
`go/service/history`, has two paths.

1. Public `api/updateworkflow/api.go` calls FindOrCreate then Admit.
   Acceptance can find that in-memory update. Rust does the same in
   `engine/updates.rs` under `rust/crates/temporal-history/src`.
2. Running `api/reapplyevents/api.go` gets the target registry before
   applying the event. `ndc/workflow_resetter.go` calls Find to skip
   duplicates and adds an admission to mutable state without inserting
   the new update into that registry. Rust uses the same ordering in
   `engine/reset/reapply.rs`. A reset instead rebuilds a new branch.
3. On an in-memory miss, Go `workflow/update/registry.go` Find looks
   for a completed update. An admission exists, so GetCompletedUpdate
   in `workflow/mutable_state_impl.go` returns Internal (update has
   not completed). Find wraps that error in a Completed update. Only
   NotFound would return nil and allow TryResurrect in
   `api/respondworkflowtaskcompleted/workflow_task_completed_handler.go`.
   Rust mirrors this in `workflow/event_loader.rs`,
   `workflow/update/registry.rs` and `engine/commands.rs`.
4. Acceptance against Completed fails the task. Reconstructing the
   registry from persisted state includes admissions, which explains
   why a subsequent task can succeed. This is source attribution.
   The test observes protocol behavior and history, without instrumenting
   the registry or measuring cache eviction.

Direct ReapplyEvents is a real History path. The fixture synthesizes
the source event and controls when polling starts. It does not establish
how often a live replication conflict produces that ordering. The public
control exercises an already running workflow after its first task commits.
It does not cover concurrent admission, failover or every SDK.

## Evidence

[Paired job 162805217860](https://github.com/auenkr/temporal-rs/actions/runs/52612246683/job/162805217860)
at `d7d8d33ef` passed with [trace 18182722869](https://github.com/auenkr/temporal-rs/actions/runs/52612246683/artifacts/18182722869).
The earlier [compile failure](https://github.com/auenkr/temporal-rs/actions/runs/52611437910)
was missing SDK imports and never reached the comparison.

Both Rust and pinned Go produced nine events for the public SDK case.
After the initial four events the update task completed on attempt one,
with acceptance at 8 and completion at 9. A single bare remote admission
at event 3 before polling produced ten events on both. Event 5 failed
with BadUpdateWorkflowExecutionMessage in Completed state. Attempt two
accepted at 9 and completed at 10. Both controls checked SDK duplicate
result runID/1, unchanged history and replay. No attachment, negative
guard call or duplicate remote event was needed to trigger the failure.

The same job also passed the original 16 HTTP receipts, SQL checks,
missing-update guard and replay. Keep the retry visible as a shared
running-branch reapplication issue. No runtime workaround was applied.
Take the net diff from `a1c56000e` to exclude temporary activation.
