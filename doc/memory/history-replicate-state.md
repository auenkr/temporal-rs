# ReplicateWorkflowState: closed runs already present

`t3/history-replicate-state` from `19f61b497`. Actions `52045078005` passed
`40a2e26840d9d7a5960d1e948fd785b250f0ec34`; `52045077392` check job passed
formatting, Clippy, build, Rust tests, Go harness and encoding comparison.
Use `history-replicate-state.yml`, `EVALS_SCENARIO=history_replicate_state`,
one iteration, disposable PostgreSQL pairs, Go `6f1263af4e13f70502187053004d4680d582e043`
then Rust History only. The harness asserts the direct History peer, four PIDs
and actual executable paths. This is a single cluster with NDC enabled, not a
remote stream. The source is a cloned persisted closed workflow snapshot.

Go only constructs its NDC receiver with `enableGlobalNamespace: true`.
The normal template yielded a recovered nil pointer in `52042230346`; use
the same transformed pinned template on both sides. `52043048979` exposed
Rust rejecting the ordinary unchanged CHASM workflow root. Only an identical
single root can now pass the nonempty snapshot guard, including metadata
and payload. The existing local tree and branch token remain authoritative.

The RPC routes by embedded execution info. On the legacy path, a matching
last event with no HSM changes is a no-op, not a state replacement. A gap
returns Aborted with RetryReplicationFailure identifying the local last item
and zero end bounds. Both paths were retried. Running input, invalid UUID,
invalid history index and empty items check exact messages and codes. A
missing run with an unknown source returns the pinned client lookup error
twice and leaves no readable run.

For a completed run with identical event history, an advanced transition
applies the snapshot and refreshes tasks in a passive transaction. Forced
database reloads after delivery and replay saw `replicated-closed-queue`,
unchanged execution state, branch histories, root and next event ID 10.
The final transition count was 7 on Go and 6 on Rust; the fixture advances
each side's own count, not a shared absolute count. Two older deliveries
returned Aborted with exact local/source text and SyncStateFailure details,
without replacing the newer queue. A second running workflow's entire
database mutable state compared equal before and after.

Not covered: importing a missing run from a configured source, remote event
backfill, divergent histories, active failover, changed legacy HSM trees,
changed CHASM nodes or cross-cluster parent verification. These controls do
not establish parity for arbitrary replication streams or SyncWorkflowState.
