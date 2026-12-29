# Normal Worker startup with multiple local restore targets

Base 95ea49775. Use manual worker-restore-live.yml path `startup-routing`. [Actions 52606353848](https://github.com/auenkr/temporal-rs/actions/runs/52606353848/job/162784961601) passed on d73c6aee2. Artifact 18182150436 includes both lifecycle logs and the formatted fixture. Both server builds used tracked sources without registration overlays. Go 6f1263af4e13f70502187053004d4680d582e043 supplied Frontend, Matching, History and Operator inputs on fresh PostgreSQL databases per arm.

## Configuration

Keep the dedicated local control namespace in TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE. Set exactly one restore selector when restore is wanted. No selector leaves the existing no-provider path. The selectors do not enable the Worker themselves.

* TEMPORAL_WORKER_RESTORE_EVAL_TARGET retains the existing single pre-registered target.
* TEMPORAL_WORKER_RESTORE_EVAL_TARGETS accepts comma-separated names which must all exist when the Worker starts.
* TEMPORAL_WORKER_RESTORE_EVAL_DISCOVERY_TARGETS accepts comma-separated exact names. Existing targets bind immediately. Only NamespaceNotFound can reserve a missing name. The first eligible registry lookup pins its UUID for the process lifetime.

For example, use `evals-restore-target,evals-restore-second` without spaces. Empty entries, duplicate names, wildcards, system and control targets are invalid. Existing local registration, active cluster, batch and replication checks remain in place. No scanner or deployment construction changed.

## Evidence and limits

Ten invalid launches failed before the eager Worker started as PID 18799, including a missing target. Discovery tested nine invalid launches and confirmed workflow and activity pollers for PID 19170 while the second target still returned NotFound. The same process subsequently handled both targets. A missing UUID stopped with NamespaceRestoreStopped. A real excluded UUID returned InvalidArgument before and after binding.

Both arms reused workflow IDs across namespaces. Crossed restore IDs stopped nonretryably with zero processed. Rejected jobs left restore records and config versions unchanged. The second target processed three executions while the first stayed unchanged, then the first processed one. Each valid result agreed with its memo. Both activities ran on attempt one. The excluded target stayed unchanged and the original system jobs stayed pending.

The valid jobs ran sequentially. Concurrent checkpoints have separate fixture evidence. These runs do not cover deletion and re-creation, automatic remote routing, or stock system queue polling. Preserve the scanner owner's build_with_restore delegation with retention absent and retain any mixed-transfer options when integrating the workflow.
