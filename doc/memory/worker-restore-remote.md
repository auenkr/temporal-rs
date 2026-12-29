# Restore routing to a named peer

The [combined routing and metrics comparison](https://github.com/auenkr/temporal-rs/actions/runs/52588794049/job/162724558318) passed on `f2e690922`, which added only a disposable trigger to `a05fbb623`. The runner compared 15 completion traces, 15 refresh traces and 15 counter traces with pinned Go, including retrying a peer dial, peer removal and changing the active cluster. The server composition check, routing guards and Go resume also passed. [Artifact 18174481806](https://github.com/auenkr/temporal-rs/actions/runs/52588794049/artifacts/18174481806) retains the outputs. These are recording-client checks. Live inter-cluster transport requires separate evidence.

Base f0ebb5ec3 includes scoped discovery. Preserve the separate metrics capture and argument if integrating 7aacd77ea. No shared Worker startup edits are required.

## Scope

The explicit `build_replicated` constructor requires a registered local control namespace and one pre-existing global eval target, initially active here and replicated to the named peer. It retains the dedicated-name, UUID, control, batch and replication exclusions. Both local-only constructors and discovery still reject global targets. Stock startup supplies no restore provider.

At startup the constructor checks the peer's enabled metadata, RPC address and Admin client construction. Each remote attempt consults cluster metadata and the client bean again. Local calls keep the local client. A third destination during a page gets a retryable error before any Admin call. InvalidArgument would mark the execution skipped. The registered activity rechecks the pinned target on entry and permits removal of the peer or failover to it while local membership remains. This lets the existing restore check issue FAILED to the new active when the same restore is still running.

## Comparison

Pinned Go `service/worker/restorenamespace/activities.go` rereads membership and selects the active cluster before each attempt in refreshExecution. It obtains the destination's Admin client in refresh. The paired fixtures record client resolution separately from actual RPCs so a connection failure cannot masquerade as a failed refresh RPC.

Run 52582663180 matched the provider traces but failed the server compile because the remote Admin client needed coercion to the service trait inside Result. The corrected branch wraps the resolved client in Ok after propagating lookup errors.

[Run 52585713425](https://github.com/auenkr/temporal-rs/actions/runs/52585713425/job/162713936665) passed on ec4717fb21a4a2dd93f9b15d6d5f378dc3e1be3c against Go 6f1263af4e13f70502187053004d4680d582e043. Artifact 18173795604 contains the paired traces. The runner reported no formatting changes. Final workflow worker-restore-completion.yml is manual only.

All 15 refresh and 15 completion rows matched. After a failed peer dial, both implementations retried that dial and refreshed the peer once. Removing the peer instead ended the loop after three registry reads with no peer RPC. Switching active during the first failure gave active, standby, active in four reads. None of the three cases skipped or canceled the execution. Six Worker tests, two server guard tests and Go resume from the Rust heartbeat passed.

These are recording registry and Admin tests plus server scope tests. They do not establish live cross-cluster connectivity, replicated SQL convergence, endpoint rotation, automatic polling, or deployment readiness. The scoped constructor requires a configured peer at startup. The retry case exercises loss during activity execution.
