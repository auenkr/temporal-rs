# Sequential DLQ workflow driver handoff

The [activity replacement comparison](worker-dlq-replacement.md) at
`030b391cdf40a8a94b25681e5c7cf0f38c72c6dc` kept workflow drivers alive.
This follow-up replaces the driver after every new activity attempt. It
uses pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Rust in
both alternating orders, with separate MySQL and PostgreSQL tables per
order and operation. Each merge uses ten attempts across two pages and
one final replay. Each purge uses three attempts and one final replay.

## What is persisted

The [supervisor](../../evals/worker-dlq/handoff.py) waits for process exit,
then records the driver, PID, operation, attempt, delay, monotonic retry
deadline, outcome, progress and completion flag in SQL. Before spawning
the next driver it reads the journal back in sequence and waits until the
persisted deadline. The first two failures of each retried operation
produce waits of 100 and 120 ms for AddTasks or 100 and 200 ms for delete.
Each process receives the same fixture inputs and the prior journal. It
reconstructs progress from outcomes and checks the operation and attempt
sequence. The supervisor checks progress against the stored checkpoint.

Read and delete results cross the language boundary as base64 Temporal
Payloads protobuf messages. A successful enqueue has no payload. A lost
reply replays as a retryable failure. The [Go driver](../../evals/worker-dlq/replacement_test.go.inc)
runs the SDK test environment from the start and supplies previous activity
results, including failures. A synthetic nonretryable error at the next
activity boundary stops this test environment so progress can be queried.
That stop signal is excluded from the journal. The [Rust driver](../../rust/crates/temporal-worker/src/dlq/tests/comparison/replacement.rs)
rebuilds synthetic workflow history, consumes recorded attempts and pauses
before another live dispatch. After completion the opposite runtime must
reproduce the final query using only the journal. SQL call counts must
remain unchanged on that replay.

## Effects and limits

The [destination](../../evals/worker-dlq/destination.py) commits each RPC
before simulating reply loss. IDs 0, 1 and 2 are delivered three times
each. No deletion occurs before the third enqueue succeeds. Delete through
2 removes three rows but loses its reply. The next attempt also loses its
reply. Acknowledgement of zero on the third attempt moves merge progress
from zero to three. Cursor `00ff80` then selects IDs 3 and 4. Only ID 3 is
written and deleted, for ten writes and four messages processed. ID 4
survives. Standalone purge deletes through 2, reports last ID 2 and zero
processed, leaves ID 3 intact and produces no Admin writes.

These are isolated Actions fixtures. The SQL journal is a harness format.
It does not exercise Temporal server history transfer, server timers,
workflow task polling or SDK sticky caches. One supervisor, one host clock
and orderly process exit are assumed. The destination commit and journal
write are separate transactions. Recovery after an arbitrary crash between
them, concurrent ownership and exactly-once delivery remain outside scope.
No production workflow, retry policy, selector or queue registration changed.

[First passing job](https://github.com/auenkr/temporal-rs/actions/runs/53284610205/job/165014972844)
at `ebbb069385fd8cde0e9d8be4f37c4b2b0b912bd3` ran all eight combinations.
[Artifact 18461120774](https://github.com/auenkr/temporal-rs/actions/runs/53284610205/artifacts/18461120774)
contains the driver sequence and progress in `handoffs.log`, activity PIDs
in `workers.log`, normalized effects for both orders and the formatting
patch. The next commit applies that patch and checks each transition
against the last persisted retry, progress and completion fields.
