# Durable resize allocation across allocator and Worker replacement

The [previous fixture](worker-controller-resize-revisions.md) assumed exactly
one reservation per intent. The [PostgreSQL fixture](../../evals/worker/testdata/deployment_allocator_test.go)
replaces the target file with two tables in the Actions job's disposable
database. Only the isolated revision case uses them. The receipt-only
control continues to use its original storage and protocol.

## Transaction boundary

`eval_resize_targets` holds issued revision, applied revision and capacity.
`eval_resize_ops` binds `(target, operation)` to one revision and desired
size. A second uniqueness constraint covers `(target, revision)`. The
operation encodes namespace, workflow ID, run ID and activity ID. The
harness chooses the activity ID before scheduling and never reuses it in
that run. Attempts, process IDs and language are excluded. Reuse with a
different size fails. An application needing identity across rescheduling
or continue-as-new must carry a stable business ID across that boundary.

An allocator inserts the target if absent and locks its row before checking
for an existing operation. Only a new operation increments the target's
counter. A duplicate returns its original revision even after a newer
reservation. The fake provider repeats allocation from each Worker's actual
activity metadata, requiring an existing mapping and the same revision as
the scheduled payload. A separate transaction locks the target again and
compares the revision and desired size before updating capacity and applied
revision. The second check closes the race with intervening reservations.

## What restart means here

For both `miss-7` and `miss-2`, a disposable allocator process commits and
exits with code 42 before any dispatch. A new process must find the original
revision. The harness then recovers it again and signals the driver. No
process-local counter survives. The workflow replays the recorded signal,
and the two attempts run on opposite Workers. PostgreSQL stays up. This
covers allocator loss after commit, without testing database failover or
an automatic outbox for an abandoned reservation. A trusted caller must
still recover and deliver that operation in order.

The simulated provider owns capacity in the same database as its fence.
The pinned ECS UpdateService call cannot join this transaction or enforce
the revision. A database check followed by an external write still allows
an old call to land last. All writers must cooperate. No AWS, production
polling or runtime defaults change.

## Focused evidence

[Actions 53051129135](https://github.com/auenkr/temporal-rs/actions/runs/53051129135)
passed at `5da9067ee65c783e889446f4971275f14d2843fc` from `5f5fbcead`.
Use `deployment-provider.yml` with `controller_lifecycle=validation` and
`public_delete=false`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53051129135/artifacts/18365233233)
contains `rust-go/provider.log`, `resize-revision.tsv`, `resize-guard.tsv`
and all 11 resize histories replayed by the Go SDK.

Sixteen concurrent calls over independent PostgreSQL connections requested
eight distinct operations twice each. They created exactly revisions 1–8,
with both callers agreeing for every key. Conflicting size reuse failed.
The same key on a different target received revision 1 independently.

Driver `01a2ce56-6dbf-765e-b92a-6de61e90b9b5` recorded these outcomes.

| Handoff | Allocator processes | Independent write | Retry | Later resize |
| --- | --- | --- | --- | --- |
| Rust to pinned Go | 26979 exited, 26988 recovered 1 | Revision 2 set four | 1 rejected, four retained | 3 set seven |
| Go to fresh Rust | 27141 exited, 27150 recovered 4 | Revision 5 set four | 4 rejected, four retained | 6 set two |

The receipt-only control still overwrote four with seven and two respectively.
The simulated provider repeated allocation on behalf of both languages using
their real activity frames. The Workers themselves need no database access.
