# Eager standalone activity handoff from Rust History to Go

## M2 integration

Use only `f25e611114bd20cccf98154b0b69a160e695c69e` on `3f5351a42`. It includes the implicit case, namespace override and Matching readiness probe. It preserves M2's shared lease fix `b02477f3b` and excludes the old branch's test boxing commit `67104df14`. The original executor tests have identical blob `7114cf43bcbe85f6bcf844362f52551d572e6628` on both base and pick.

[Default-stack Actions check](https://github.com/auenkr/temporal-rs/actions/runs/52097512362/job/161090513648) passed on the pick. The log explicitly reports `session_activities_follow_the_worker`, `session_activities_need_a_bound_worker` and `a_single_session_worker_is_named_by_its_identity` passing. No stack override or test edits. [Base check](https://github.com/auenkr/temporal-rs/actions/runs/52096470552/job/161087158794) also passed these tests.

[M2 paired run](https://github.com/auenkr/temporal-rs/actions/runs/52097515593) passed on the first attempt. Go job 161090524485 and Rust job 161090524864 observed the Matching unload and passed the same checkpoint, rejection and completion checks below. Go completed Rust run `68cc77e0-650d-43d5-ab55-791f23f1d010` using its original token. Earlier branch history below explains the failure investigation only.

## Scope and prerequisites

The previous [unsupported start](https://github.com/auenkr/temporal-rs/actions/runs/52088907610/job/161064640012) reached a History listener with no ActivityService registration. Frontend and the generated gRPC trait already existed. Component tokens also hit a workflow-only heartbeat validation that rejects the empty workflow ID used for standalone activities. The branch registers the service alongside Nexus, routes by activity business ID and uses `activity.activity` as the CHASM root archetype. The heartbeat route validates the component reference and loads the run before comparing execution and namespace ownership versions.

The base `eb25aaadc` includes `activity_failback_implicit` and the `standalone-ownership` namespace override for `history.enableTransitionHistory`. Keep this override. Pinned Go cannot write a global CHASM execution with classic replication alone. Rust persists an eager started root, attempt, request, outcome, visibility and heartbeat nodes using the shard's current pointer and run leases. The stream converts activity SyncVersionedTransition tasks to full persisted snapshots using the existing state sanitizer. This does not implement a generic mutation sender.

## Actions evidence

Use `namespace-smoke.yml`, `global_restore=true`, `history_case=activity_failback_implicit`. Only standby History changes against pinned Go `6f1263af4`, with PostgreSQL and default namespace refresh. Unsupported start now fails the case.

- [First passing pair](https://github.com/auenkr/temporal-rs/actions/runs/52092244739) at `41a7af04a` exercised real eager starts and cross-cell checkpoint reads. [Initial CI](https://github.com/auenkr/temporal-rs/actions/runs/52092349540) found two redundant struct updates and a debug stack overflow in `session_activities_follow_the_worker`. The fix boxes the large test futures and keeps every assertion and the default stack size.
- [Final pair](https://github.com/auenkr/temporal-rs/actions/runs/52094537592) at `231d94f148058620677295824b787ff871506466` passed on the first attempt, Go job 161080897344 and Rust job 161080897587. Rust run `ba3c5acb-6a24-44c1-90c8-44b51c1ecce2` returned an eager token at attempt 1. Go decoded the replicated activity and run IDs, attempt, heartbeat count 1, payload and timestamp before failback. Token, explicit-run ID and omitted-run ID writes then returned FailedPrecondition with NamespaceNotActiveFailure for `standalone-ownership`, current `standby`, active `active`. After each rejection each database retained its pre-write CHASM paths, metadata and data. Returning Go completed the execution using the original Rust token and returned the exact result and completed status. The workflow case retained its single poll, stale responses, replay and bounded duplicate checks.

## Empty workflow poll evidence

The original [failed poll](https://github.com/auenkr/temporal-rs/actions/runs/52088907610/job/161062758779) logged only a nil error. Its standby Matching artifact shows `NamespaceStateChange` unloading partition 3 of `smoke-0e923832-3f87-455b-94ce-23a2bd09c8f8` at 09:38:46.918 UTC. [Instrumented failure](https://github.com/auenkr/temporal-rs/actions/runs/52093765552) identified an empty response, nil execution, zero token bytes, zero started ID and nil error. Matching loaded `smoke-becf084e-90d1-4eed-8962-53e348df8e4a` for Poll at 10:21:20.853 UTC and unloaded it for `NamespaceStateChange` at 10:21:22.691 UTC. The subsequent InitError occurred after the unload. Go Matching's `onNamespaceStateChange` removes partitions on promotion and `PollWorkflowTaskQueue` maps `errNoTasks` to empty success. The evidence is consistent with the poll racing Matching's own namespace refresh. History probes alone cannot establish Matching readiness.

Before promotion the fixture now loads a dedicated unversioned partition on standby Matching. After promotion it checks `OnlyIfLoaded` until Matching reports FailedPrecondition with `partition was not loaded`. This observes removal without polling the actual worker queue, modifying cache intervals, adding fixed delays or retrying an empty worker response. The failed runs remain visible.

## Limits

The verified path is immediate eager dispatch with the worker completing on Go after failback. Rust does not implement non-eager matching dispatch, heartbeat timers, timeout/retry processing, standalone terminal or operator RPCs, full ID conflict/reuse semantics, callbacks, links or visibility indexing for this root. The initial eager path does not enqueue start-to-close or schedule-to-close timers. Do not rely on it for abandoned work. The experiment does not verify reverse CHASM replication, restart recovery, or all Describe fields. Full standalone lifecycle parity remains open.

[CI check job](https://github.com/auenkr/temporal-rs/actions/runs/52093782459/job/161078494513) passed at `9db2fecf0`, the same Rust code as the final pair. The subsequent change was the Go Matching readiness probe in the eval harness.
