# Restore completion and per-execution refresh

Base `4c4ff3482`. Take the net changes on wip/dec29-restore-refresh.
The earlier wip/dec29-restore-provider is superseded. Its first Go
recorder missed the variadic gRPC options. The corrected version and the
execution refresh tests share one build on the requested base.

[Actions 52553577205](https://github.com/auenkr/temporal-rs/actions/runs/52553577205/job/162601979081)
passed on `506bf1ae1` after runner formatting. [Artifact 18158371877](https://github.com/auenkr/temporal-rs/actions/runs/52553577205/artifacts/18158371877)
contains the revision, pin, formatting patch, test log and paired traces.
The final workflow is manual only. No migration, deployment, service
startup or shared queue guard changed.

## CompleteRestore

The pinned Go package at `6f1263af4e13f70502187053004d4680d582e043`
ran its own CompleteRestore and NextCluster tests plus two recording
fixtures. Rust dispatched CompleteRestore through its registered activity.
All 15 completion rows agreed on read count, close destination and state,
success, retry or non-retryable type and message. A matching completed
restore succeeds on the first read even with a behind config version.
Otherwise the second lookup is authoritative, including after a first
lookup error. A changed restore or missing namespace stops before writing.
Failover requests FAILED on the new active cluster. FailedPrecondition
stops the job and Unavailable stays retryable. The provider requires an
explicit refresh implementation and uses the namespace registry and a
cluster-specific Admin client resolver. Tests use recording dependencies.

## RefreshWorkflowTasks

All 12 per-execution traces matched on registry reads, ordered cluster
calls, skipped status and cancellation. Both sides checked the namespace,
workflow and run IDs, archetype 77, minimum config version 9007199254740993
and namespace preemptable caller. Despite standby-first configuration the
active cluster ran first. A transient failure on both clusters produced
active, active, standby, standby. Removing standby after a failure prevented
a further call. NotFound finished a cluster without skipping. NamespaceNotFound
retried. DataLoss and InvalidArgument marked the execution skipped while
allowing remaining clusters to run. Multiple terminal errors still yield
one skipped execution. Cancellation interrupts retry without advancing a page.

Rust's paused-clock control checked delays of 1, 2, 4, 8, 16, 32, 60 and
60 seconds and reset on a new cluster. The Go fixture uses short package
test intervals, so wall-clock parity was not measured. The dedicated
restore namespace rejection test passed.

## Outstanding integration

The execution helper is one component of RefreshExecutions. A page driver
still needs the initial version and running-state wait, ongoing registry
watch, visibility count and listing across namespace divisions, archetype
resolution, shared configured limiter, bounded concurrency, progress
heartbeats, checkpoint recovery and metrics. The Rust registry exposes
namespace-wide cluster membership. Business-ID-dependent routing was not
tested. No live namespace, persistence mutation, real remote Admin call,
delete operation or automatic default queue polling was exercised.
