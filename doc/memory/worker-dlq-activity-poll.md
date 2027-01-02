# Direct DLQ activity polling across sequential worker replacements

## Integration order

For the next Codex integration, take the complete range from
`a10e3e007722c833e0e813bf570d02cb974cf87a` (exclusive) through the tip of
`t3/worker-dlq-activity-poll`. This includes `ef615aeec` and `91c539761`
from [direct workflow polling](worker-dlq-poll.md), verified together in
[Actions run 53296283882](https://github.com/auenkr/temporal-rs/actions/runs/53296283882/job/165051744852).
If that pair is already present, integrate only the commits after
`91c539761e04e1389fd5532fd3c68c89ac246c7f`. The activity comparison relies
on the exact-run preflight, workflow poller and cold queries from that pair.

## Ownership and evidence

The [server comparison](../../evals/worker-dlq/server_test.go.inc) starts a
new process for each workflow step and activity attempt. The supervisor
waits for exit before starting any successor. It passes expected execution
and activity identifiers and reads workflow progress. Each worker polls
Frontend and submits its own response. No task tokens, activity inputs or
activity outputs are relayed. The separate journal and handler controls
still exercise their original synthetic delivery paths.

The [Rust child](../../rust/crates/temporal-worker/src/dlq/tests/comparison/replacement.rs)
checks the pending attempt with DescribeWorkflowExecution, then runs the
standard Worker with the scoped activity registry, one poller, one slot
and no workflow pollers. Its first synthetic destination call cancels
polling while the slot is held. The worker gets ten seconds to finish
all shard calls and submit the result. The [Go SDK child](../../evals/worker-dlq/server_worker_test.go.inc)
checks delivered activity metadata and waits at the destination for the
worker stop signal before continuing under the same drain allowance.

The [SQL destinations](../../evals/worker-dlq/destination.py) commit before
returning selected errors. The server owns retries. Describe records the
failed worker identity, next attempt, failure and retry interval. History
provides successful start and completion identities, attempt counts and
start times. Intermediate failed attempts have no separate start events in
history. The comparison checks their completion against the prior due time.
SQL independently verifies unique processes, shard payloads, duplicate
writes, the opaque page cursor and the exact surviving message.

These are isolated Actions fixtures with a generated namespace and one
active execution at a time on the dedicated activity queue. Preflight
cannot fence competing owners. Temporal runs on pinned Go
`6f1263af4e13f70502187053004d4680d582e043` with ephemeral SQLite. MySQL
and PostgreSQL back synthetic History and Admin effects only. This does
not exercise production routing, real DLQ storage, overlapping workers,
process kills, sticky handoff or production activation. Selectors and
service defaults are unchanged.

## Actions evidence

[Job 165080309725](https://github.com/auenkr/temporal-rs/actions/runs/53305377660/job/165080309725)
passed at `2788c16e9dfc40651a53c611995c97378e7d8465`.
[Artifact 18471315228](https://github.com/auenkr/temporal-rs/actions/runs/53305377660/artifacts/18471315228)
includes the eight protobuf histories, `server.log`, SQL traces and the
formatting patch applied before compilation and incorporated with this note.

Both starting orders passed merge and purge on both destinations. The 52
activity deliveries yielded 28 completions and 24 server retries. Re-enqueue
backoffs were 100 and 120 ms, delete backoffs 100 and 200 ms, with a limit
of ten attempts. The 36 workflow completions alternated as expected. Each
pair of cold queries agreed. Merge completed at last ID 3 with count 4,
wrote IDs 0 through 2 three times each and ID 3 once, and preserved ID 4.
Purge completed at last ID 2 with count zero, made no Admin writes and
preserved ID 3. Lost delete replies led to affected counts of 3, 0, 0.
