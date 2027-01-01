# Upgrading the private ECS supervisor to release receipts

The [pre-receipt supervisor](../../rust/evals/ecs_supervisor_878bd5ea9.rs)
is the source from `878bd5ea94f392dd2f31f9bdfaab1a8230b099df`. Actions checks
its Git blob ID and includes it under a separate test module. Both versions run as
separate processes compiled with the same current test dependencies. This
checks source and database compatibility, without testing a historical binary
or multiple toolchains. The [upgrade harness](../../evals/worker/testdata/controller_ecs_upgrade_test.go)
starts with the previous admission and claims tables and no `eval_releases`.

The [new supervisor](../../rust/crates/temporal-worker/src/deployment/ecs_loopback/supervisor.rs) previously assumed
the fixture created `eval_releases` before startup. It now takes a transaction
advisory lock among initializers, checks that the existing admission row and
claim columns are accessible, creates the journal if absent and validates its
two required columns and epoch primary key before reporting online. A failure
or timeout prevents admission. Initialization does not create missing ownership
state, rewrite the epoch, clear claims or copy earlier releases into the journal.

## Planned rollout and rollback

1. Keep scheduling paused and retain one authoritative PostgreSQL store.
   Preserve ownership, child state and claims. The initializer needs schema
   access and permission to create the journal when absent.
2. Allow the old supervisor to finish confirmed work, stop and join its child,
   and release. Check for unresolved claims. Initializing while an old Worker
   is present does not authorize a competing launch.
3. Join the old supervisor before handing off. Require fresh acquisition by
   the new supervisor. An old release without a receipt cannot be replayed as
   confirmed. Retain independent evidence of any ambiguous transition.
4. For a planned rollback use the same quiescence procedure. Keep the journal
   intact. The old supervisor ignores it and creates no receipts. Re-upgrading
   preserves those gaps. Never backfill from an idle slot or an epoch counter.

This covers the immediate predecessor only. It does not validate arbitrary
older schemas, concurrent mixed dispatch, or untracked stock Go writes.
See [shutdown recovery](worker-controller-ecs-shutdown.md) for the limits of
historical receipts. Shared polling and automatic failover stay disabled.

## Focused evidence

[Actions 53070237762](https://github.com/auenkr/temporal-rs/actions/runs/53070237762)
passed at `70b81dcbc68bff0b8468348f622a306c91bdfc57` from `c5df7770a` with
`controller_lifecycle=ecs-loopback` and `public_delete=false`. The
[artifact](https://github.com/auenkr/temporal-rs/actions/runs/53070237762/artifacts/18374400230)
contains `ecs.log`, pinned modules and pre-build formatting. All ten planned
cutover cases and nine scheduled replacement controls passed.

Two initializations preserved each complete admission row and the exact claim
contents. All three journals initially contained zero receipts. Active and
released cases each ran old → new → old → new with independent wire sequence
`[6, 5, 4, 3]`. Only epochs 2 and 4 had receipts matching their actual owners.
A legacy lost reply left the original owner and claim in place, denied both
recovery and acquisition, and sent `[7]` once. No capacity reads occurred.
