# Executions scanner dry run

Current behavior on `wip/m5-executions-deep` is documented below under First history batch. The original shallow-only configuration requirement applies through `9187cd330`.
Branch `wip/m5-executions-dry-run` builds on `819deb3cc`. The isolated global worker now has seven scoped scanner registration paths. Five have guarded implementations and two (build ID and executions) only report proposals. None start a scanner workflow by default.

## Scope and guards

Pinned Go and Rust SQL both return Unimplemented for ListConcreteExecutions. The comparison therefore reads specific stored executions through both execution managers. Go runs the scanner task's validate and handleFailures methods with a mock namespace registry and mock Admin client. Rust resolves the same namespace from SQL via its registry, applies shallow validation and logs findings. The execution activity has no repair client.

The worker-batch global worker requires all of the following for this binding.

- `TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE=evals-schedule-unknown` and the shared loopback PostgreSQL guard for `temporal_scanner_eval` and `temporal_scanner_visibility_eval`
- `TEMPORAL_WORKER_EXECUTIONS_DRY_RUN=1` and `worker.executionsscannerenabled=true` (disabled by default)
- `worker.executionenablehistoryeventidvalidator=false`, positive host and shard QPS and a nonnegative data buffer
- `TEMPORAL_WORKER_EXECUTIONS_KEYS` containing a JSON array of 1–100 distinct workflow/run pairs, each supplied as `[shard, workflow ID, run UUID]`. Shards must be in range, workflow IDs must start with `execution-read-` and run UUIDs must be canonical and non-nil.

The activity checks the namespace and queue, verifies each returned execution identity and reads serially at the smaller configured rate. This does not establish automatic enumeration, concurrent shard scheduling, contiguous history validation, real worker polling or repair behavior. A missing update timestamp produces a validation warning and no tags, so an empty tag list alone cannot certify a healthy execution.

## Paired evidence

[Actions 52263246032, job 161622029117](https://github.com/auenkr/temporal-rs/actions/runs/52263246032/job/161622029117) passed at `faf2805c7` against Go `6f1263af4e13f70502187053004d4680d582e043`. [Artifact 18036543182](https://github.com/auenkr/temporal-rs/actions/runs/52263246032/artifacts/18036543182) retains the key manifest, oracle, Rust result and formatted sources. Both disposable PostgreSQL databases defaulted to read-only transactions after seeding. Ordered snapshots of all seven execution rows were identical before and after comparison.

The ordered shard, workflow, run, proposed deletion and tag reports matched exactly across two shards. There were 13 tags across four executions.

- Clean boundary IDs 1 and 5 passed. IDs 0 and 6 each failed in all five maps (activity, timer, child, request cancel and signal).
- A completed execution aged 100 days exceeded one day of retention plus 90 days of buffer. Go issued exactly one mocked Admin delete with the expected namespace, archetype, workflow and run. Rust proposed only that run. Retention short-circuited its invalid signal.
- A two-day-old completion and a 100-day-old running execution each reported one invalid signal without deletion.
- Missing last update and an empty version history item list both produced no tags or proposals.

Rust also rejected the default deep validator configuration and empty, out-of-range, wrong-prefix and duplicate manifests. Pre-cancellation produced no findings and the successful activity sent a heartbeat. The test invoked the activity directly and compiled the server binding. It did not start a service.

## First history batch

On `wip/m5-executions-deep` after `9187cd330`, the binding honors both values of `worker.executionenablehistoryeventidvalidator` (default true). The explicit dry-run, namespace, database, inventory and scanner enablement guards still apply. The number of bindings is unchanged. This remains a read-only proposal activity.

[Actions 52264457997, job 161625994250](https://github.com/auenkr/temporal-rs/actions/runs/52264457997/job/161625994250) passed on `d13905557` against Go `6f1263af4e13f70502187053004d4680d582e043`. [Artifact 18036528962](https://github.com/auenkr/temporal-rs/actions/runs/52264457997/artifacts/18036528962) retains both Go reports, the Rust comparison and the runner-formatted sources adopted in the follow-up commit. The same 12 execution rows and four history nodes were snapshotted before and after both modes in a disposable read-only PostgreSQL fixture. All snapshots matched.

Both implementations returned 13 shallow tags and 17 tags with history validation enabled. Only the expired execution led to a mocked Admin deletion and Rust deletion proposal in each mode. The additional four history_event_id_validator findings were for missing update time with no first batch, absent history, only node 2 present and a nonzero current version history index pointing to a missing batch. A shallow validation error can still lead to a history check. A shallow finding short-circuits it.

Pinned Go reads the current branch's raw event range [1, 2) with page size one. It accepts a gap between nodes 1 and 5. Empty version history items skip the check and a malformed token produces no finding. A missing batch requires a second execution read. A stale in-memory reference to an absent run suppressed the finding in both implementations. This simulates the result of retention cleanup without deleting anything. DataLoss follows the same recheck path in code but was not separately injected. The test covers neither whole-history continuity nor a live cleanup race. No service polling or automatic starts were introduced.
