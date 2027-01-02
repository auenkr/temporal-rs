# Direct DLQ workflow polling with sequential ownership

Base `a10e3e007722c833e0e813bf570d02cb974cf87a` used a
[workflow task relay](worker-dlq-server.md). The new [Rust child](../../rust/crates/temporal-worker/src/dlq/tests/comparison/replacement.rs)
uses the standard [Worker polling loop](../../rust/crates/temporal-workflow/src/worker.rs)
and its normal Frontend client, history handling, eager activity eligibility,
workflow completion, query response and shutdown paths. The [supervisor](../../evals/worker-dlq/server_test.go.inc)
passes an address and execution identifiers to both languages. It does
not poll workflow tasks, modify commands or send workflow completions.

The Rust child runs only as an explicitly selected ignored test in Actions.
It requires a loopback IPv4 address, generated temporaltest namespace,
exact queue and workflow ID for the SQL engine, order and operation, and
a valid run UUID. Before polling, DescribeWorkflowExecution must match
the exact execution, workflow type and queue. The registry contains only
the DLQ workflow. One workflow poller and one task slot run with cache
size zero and no activity pollers. No shared selector or default worker
registration changes. Isolation relies on the disposable namespace and
private queue. A preflight description alone cannot fence other pollers.

The supervisor waits for each child to exit before dispatching activity
work or starting its successor. Each Rust child observes pending work or
completion, queries progress through Frontend for the exact run, cancels
and awaits the poller, then writes only progress for comparison. Go runs
its SDK workflow worker with the sticky cache disabled. After completion
fresh Go and Rust workers each answer a server query and the full progress
responses must match. Alternating completion identities in real histories
are checked independently of query results.

The existing supervisor still polls and answers activity tasks one at a
time and runs their handlers in fresh processes. Synthetic destinations
commit in PostgreSQL or MySQL before selected replies are lost. The pinned
Go server uses ephemeral SQLite for Temporal persistence. This comparison
excludes production activation, direct activity pollers, sticky cache
handoff, shared queues, concurrent ownership, process kills, real DLQ
storage and Temporal SQL backend interchangeability.

## Actions evidence

[Job 165037072048](https://github.com/auenkr/temporal-rs/actions/runs/53291601560/job/165037072048)
passed at `ef615aeec3a501e5861d475667aea14bf3164a23` with Go pinned to
`6f1263af4e13f70502187053004d4680d582e043`. [Artifact 18464033849](https://github.com/auenkr/temporal-rs/actions/runs/53291601560/artifacts/18464033849)
contains eight protobuf histories, the identity and query checks in
`server.log`, per-order SQL traces and the Rust formatting patch applied
before compilation. The next commit incorporates that patch and this note.

Both starting languages passed merge and purge on each destination. There
were 36 alternating workflow task completions and eight matching pairs of
closed-run queries. All 24 server retry intervals matched the existing
checks of 100 then 120 ms for re-enqueue and 100 then 200 ms for delete.
The server used a ten-attempt limit. The four merge runs each recorded
activity attempts 1, 3, 3, 1, 1, 1. Two lost replies meant three deliveries
each for IDs 0 through 2, then one delivery of ID 3. ID 4 survived.
Progress advanced from zero to three after the acknowledged delete, then
to four with last ID 3. Purge reached attempt three, reported last ID 2
and zero processed, left ID 3 intact and made no Admin writes.
