# Executions scanner dry run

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
