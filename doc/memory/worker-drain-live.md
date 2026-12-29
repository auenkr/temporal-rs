# Graceful Worker shutdown with a running SDK activity

Base `1c8d7f324` includes the [listener ordering change](worker-drain.md).
Pinned Go revision `6f1263af4e13f70502187053004d4680d582e043`.
This fixture adds no runtime code. It reuses the migrationpoll routing
workflow and loopback lag reader in a random evals-migration namespace.

## What runs

Each disposable database pair uses Go Frontend and Matching, with a single
History process. Rust starts as a separate scoped Worker service with
eval-migration-catchup. The Go control attaches a real running SDK activity
worker to the pinned workerManager and calls Service.Stop. Its loopback
health endpoint is initialized by the fixture. The scanner is idle,
visibility close is a stub and the per-namespace manager is unstarted.
There is no Go stock service startup or Go process signal comparison.

The workflow driver stays alive. Matching dispatches ShardedWaitCatchup
on the dedicated sharded activity queue. The SDK activity, polling,
heartbeats, cancellation, retry and completion are real. Only the status
samples are simulated. No remote cluster, replication or handover runs.

## Required observations

1. Require a running first attempt with the expected identity, a heartbeat
   visible through DescribeWorkflowExecution, a later heartbeat than start
   in persisted ActivityInfo, and the target snapshot plus two lag reads.
2. Observe the named health watch transition from SERVING to NOT_SERVING
   during Rust SIGTERM or Go Service.Stop. Close the watch, require shutdown
   to return successfully and verify listener closure.
3. Before any replacement starts, require scheduled attempt two with the
   original scheduled event ID and retryable Canceled application failure
   with message `context canceled` in PostgreSQL. Reject heartbeat timeout.
   Recheck the row after a quiet interval and require no further lag reads.
   Go Stop can return before a sleeping activity reports its failure.
4. Start the opposite language in the same namespace. Require a fresh target
   snapshot and one successful poll. Verify a single scheduled event,
   one recorded start at attempt two with the new identity and prior failure,
   one linked activity completion and one workflow completion. Attempt one
   is observed through live and persisted state because retryable attempts
   need not produce separate start events. Reject timeouts, failed or
   canceled activity events and workflow task failures.
5. Require no pending activity, no persisted activity row for the run and
   stable peer PIDs. Compare normalized results across History implementations.
   Check that activity, replication task and replication DLQ tables are empty.

This covers retry after cooperative interruption. It does not claim that an
arbitrary activity finishes on its original Worker, that the stock Worker
can be enabled, or that remote replication made progress.

## Evidence

[Actions 52537370646](https://github.com/auenkr/temporal-rs/actions/runs/52537370646)
passed on `8f1221493833c8186e45d44e8bba9701ebce1f44` after runner formatting.
Artifact 18152072049 contains the exact Go pin, revision, process logs,
heartbeat times, run IDs, normalized traces and formatting patch. Rust to
Go and Go to Rust passed on both History implementations. In all four runs
the named health sequence was SERVING, NOT_SERVING, closed. The SQL retry
cause was Canceled and the other language completed attempt two exactly
once. The normalized traces matched byte for byte. Both database pairs
passed the final empty-table checks.

The workflow reuses worker-drain-scanner.go.inc from the earlier drain
comparison and migration-dedicated.go.inc from the migration poll fixture.
The Go overlays are copied only after building pinned server peers.
