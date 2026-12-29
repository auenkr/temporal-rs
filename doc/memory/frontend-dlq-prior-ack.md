# Frontend namespace DLQ refill after a prior acknowledgment

See [ordinary Worker ingress](frontend-dlq-ingress.md) for the independent
PostgreSQL collision test, both allocators and recovery limits.

## Why this case

The [Frontend audit](frontend-trace.md#remaining-incompatibility) identifies
a client-visible gap even when AdminService reports success. A fresh
GetDLQMessages can omit newly enqueued namespace updates. This affects
operator decisions after a drain. The [earlier all-Go and swap controls](m5-frontend-admin-dlq.md)
started at acknowledgment -1. Rust-first merge preserved -1 and exposed
every replacement message. That evidence did not cover merge after
a previous purge had advanced the acknowledgment.

## Isolated regression

The [manual selector](../../.github/workflows/frontend-dlq-prior.yml)
calls namespace-smoke with global_restore, remote_namespace and fixture
dlq-prior-ack. It requires disposable Actions PostgreSQL on loopback.
The [fixture](../../evals/cmd/evals/admin_dlq_positive.go) deletes test
data and restores saved metadata between cases. Never use retained data.
The six existing merge and purge cases remain enabled. The opt-in adds
three orders and nine listener windows. The [trace checker](../../evals/scripts/admin-coverage.py)
requires both purge and merge on each initial owner, one fresh listing
per window and distinct verified Frontend processes.

1. Start with an empty namespace DLQ and acknowledgment -1. The pinned Go
   writer assigns IDs 0, 1 and 2. Purge through 1 using AdminService.
   Require physical row 2 and persisted acknowledgment 1.
2. Merge through 2 with capacity 10. Require no continuation and an
   empty physical queue. Read the persisted acknowledgment again.
3. Publish three new updates with a distinct marker. Verify actual
   assigned IDs, read all physical tasks independently and compare
   each visible protobuf. Repeat fresh listings after two replacements.
4. Compare the [read-only diagnostic](../../evals/scripts/namespace-dlq-visibility.sql)
   and byte snapshots of metadata and payloads across every read.
   No acknowledgment reset occurs between purge, merge and refill.

## Observed results

[Job 162572189882](https://github.com/auenkr/temporal-rs/actions/runs/52544970813/job/162572189882)
passed at `bf55198a90bcfc868fb11ee93620a066c0ca854f` with Go
`6f1263af4e13f70502187053004d4680d582e043`. The pass confirms reproduction
of the omission. The Admin inventory paired 50 of 52 methods, 49 with OK.

| Frontend order | Ack before and after merge | Stored after refill | Each of three fresh listings |
| --- | --- | --- | --- |
| Go → Go → Go | 1 | 0, 1, 2 | 2 only |
| Go → Rust → Go | 1 | 0, 1, 2 | 2 only |
| Rust → Go → Rust | 1 | 0, 1, 2 | 2 only |

All nine checks reported `1|1|3|2|0|1` and unchanged snapshots.
The original Rust-first merge control again retained -1 and returned
all three records. With a prior purge, Rust preserves the existing 1.
[Go merge](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/namespace/nsreplication/dlq_message_handler.go#L94-L146)
attempts an acknowledgment update, but its [SQL update](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/persistence/sql/queue.go#L268-L290)
omits the version and the metadata is already at version 1.
[Rust merge](../../rust/crates/temporal-namespace-store/src/replication.rs#L455-L480)
deletes the matching letters without advancing the acknowledgment.
The common outcome here does not resolve the clean-start difference.

Preserve the Rust safeguard. Replacing a Frontend or restarting pagination
cannot recover rows below the stored acknowledgment. Pause destructive
administration and reconcile a consistent read-only snapshot with writer
records before deciding on recovery. No automatic reset, replay or schema
change was tested. Scope is sequential PostgreSQL namespace DLQ operations,
not History Queue V2 or concurrent administration.

* [Admin trace 18155208178](https://github.com/auenkr/temporal-rs/actions/runs/52544970813/artifacts/18155208178)
  SHA-256 `08455bc3447c5eaf43bc183acc6bd9fd48fc49083a250b5d943ca9fcb31aaded`
* [Frontend logs 18156395395](https://github.com/auenkr/temporal-rs/actions/runs/52544970813/artifacts/18156395395)
  SHA-256 `951fe832ebd1ccb05caaaa8209581b0171d6ef914d976569186da7ee401077be`

[Initial run 52544851668](https://github.com/auenkr/temporal-rs/actions/runs/52544851668)
failed at startup before jobs. Adding actions read permission to match
the reusable workflow allowed the run to start. On `2a6d76dde` take
`1c281714e`, `b714f2e51` and this note. Skip the temporary push triggers
and restorations. The final selector is manual-only.
