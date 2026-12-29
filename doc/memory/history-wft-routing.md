# Workflow task dispatch and deployment transitions

Take `65e41eff0` after the selective versioning and rollout work through `53d9a002c`. The older audit at `be268a7e4` predates the workflow transfer and build stamp changes in `42f063d34`. Do not reapply those changes. This follow-up needs that runtime and the paired deployment rollout helpers. It leaves the existing activity dispatch and limiter guards alone.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` resolves poller deployment before checking the scheduled behavior and deployment in service/history/api/recordworkflowtaskstarted/api.go. Modern options take precedence over deprecated deployment series capabilities. If a normal task starts on a different deployment, record its start before creating the transition so the transition cannot reschedule the task. A pinned move returns typed ObsoleteMatchingTask. Speculative starts defer transition. An exact request ID replay of an already started task bypasses new dispatch decisions.

[Actions 52241026599](https://github.com/auenkr/temporal-rs/actions/runs/52241026599) passed paired job 161550289940, artifact 18028343189 and formatting job 161550289600. Scenario history_wft_routing swapped only History on disposable PostgreSQL with Go peers.

- Each owner returned InvalidArgument for a missing build before considering a stale behavior. Stale behavior, preferred directive build red, fallback scheduled build old and a move off a pinned build all returned FailedPrecondition with exact text and ObsoleteMatchingTaskFailure. The database record version, next event ID and execution info remained unchanged on rejections.
- Modern, legacy series and conflicting options all persisted routing:blue at revision 17. Each linked event 3 to schedule 2. Same-request replay with a stale directive and changed dispatch revision returned the same start without another write.
- Public Matching polls after a simulated change of current build completed workflow tasks at events 4, 8 and 17. Pinned stayed blue throughout. Auto-upgrade moved from blue to green for the last two tasks. Existing identity, eager and queued activity linkage checks passed.

This run did not exercise speculative transitions, limiter-bearing tasks, activity poll deployment validation, or every previous rollout selector. No real deployments were changed.
