# Worker deployment and restore integration review

Source review against Worker `485874456`. Both tips descend from it via
`8da7c5a95`, including deletion parent and offline restore command fixtures.
After that common point the two sets of changed paths are disjoint.
If taking deployment `a4e169a66` with ancestry, add only `606764914`,
`b91c79b2f` and notes `257897f15` for restore. If the common history
already exists, integrate only each tip's delta from `8da7c5a95`.
Keep explicit zero child timeouts and empty child header in context.rs,
and the empty continue-as-new header in task.rs once.

## Runtime dependencies

- Deployment uses Components with existing History, namespace and dynamic
  configuration. Both simulated start directions are required. Optional
  version reads get Matching from the runner's mock via shared.matching().
  No new production client field is required. Preserve the provider default
  of None, evals-deployment- suffix check, namespace and plan equality,
  and per-namespace task queue guard.
- Restore uses build_with_restore(shared, None) in normal startup. Forward
  the optional provider through build_global and Global::with_restore.
  Require an isolated evals-restore- global namespace, distinct from batch.
  Keep deletion metadata, DLQ and scanner wiring. Register both refresh
  and complete with the restore workflow in the default registry before
  assigning BACKGROUND_HIGH. Avoid the separate concrete binding at
  6c57dc23d, which also defines with_restore.
- Preserve runner injection anchors in worker.rs (mod scanner_target and
  rust-worker hostname in build_batch), the restore None call, and the
  deployment reads::register call. Use separate disposable builds or
  explicitly scope fixture injection per scenario. Unconditionally replacing
  None with Some(restore mock) rejects a batch-only deployment scenario
  without a global namespace. The deployment hook likewise expects its own
  dedicated batch namespace.

Prior isolated evidence is [deployment](https://github.com/auenkr/temporal-rs/actions/runs/52324024731)
and [restore](https://github.com/auenkr/temporal-rs/actions/runs/52262002456).
No missing service dependency surfaced in these sources. This review adds
no runtime changes. Combined compilation and execution belong to the
consolidation owner. Neither isolated run proves combined or live operation.
