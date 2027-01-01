# Concurrent and interrupted ECS release journal initialization

The [journal fixture](../../evals/worker/testdata/controller_ecs_journal_test.go)
extends the [pre-receipt upgrade](worker-controller-ecs-upgrade.md) with a
pinned legacy supervisor holding epoch 1. The [Rust initializer](../../rust/crates/temporal-worker/src/deployment/ecs_loopback/supervisor.rs)
uses one transaction and a transaction-scoped advisory lock. A separate test
lock pauses it after creating and checking `eval_releases` but before commit.
The driver observes the blocked backend in `pg_locks` and terminates that
session. Reacquiring the migration lock after rollback lets the driver check
for an absent journal and unchanged ownership before retrying.

The driver holds the migration lock until PostgreSQL shows two waiting
initializers. Both processes use independent connections and local locks.
Their migration transactions serialize. Coming online grants no dispatch
rights. The old supervisor must still release and a new supervisor must win
admission separately.

## Compatibility checks

The earlier column and primary key check allowed an unlogged journal. The
initializer now requires an ordinary permanent table without partition
membership or row security, non-generated and non-identity fields, and an
immediate epoch primary key. A detected mismatch ends the supervisor before
it reports online. It never repairs an existing table or invents receipts.

To check preservation, the new supervisor releases epoch 2. A legacy Worker
then loses a simulated ECS reply at epoch 3. The driver compares the entire
admission row, claim and earlier receipt before and after each attempted
initialization. Only the test harness applies and reverses the incompatible
schema variants. Never convert a live journal to unlogged storage for testing.

These checks cover a disposable primary and cooperating initializers. They
assume trusted schema administration and do not validate arbitrary triggers,
permissions, external DDL races or historical data integrity. Keep scheduling
quiesced for rollout and use the existing explicit recovery procedure.

## Focused evidence

[Actions 53071597035](https://github.com/auenkr/temporal-rs/actions/runs/53071597035)
passed on `228b37e935c1a9d7e3e294a1bb2033b9bfd95b82` from `50c56fa41` with
`controller_lifecycle=ecs-loopback` and `public_delete=false`. The
[artifact](https://github.com/auenkr/temporal-rs/actions/runs/53071597035/artifacts/18373964632)
contains `ecs.log`, pinned modules and pre-build formatting. All eleven
planned cutover cases and nine scheduled replacement controls passed.

The journal case took 2.71 seconds. Backend termination rolled back the
uncommitted table. Both waiting initializers subsequently came online with
legacy ownership intact and zero historical receipts. Unlogged storage,
nullable owner, missing primary key and integer instead of bigint epoch were
each rejected without changing the epoch 3 ownership, unresolved claim or
epoch 2 receipt. After restoring the schema, initialization succeeded but
admission remained denied. The only simulated write was `[7]`, with zero
capacity reads and no independent writes.
