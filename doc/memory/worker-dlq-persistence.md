# DLQ worker handoff against Temporal SQL queues

## Cumulative integration

Take `a10e3e007722c833e0e813bf570d02cb974cf87a..t3/worker-dlq-persistence`
for the complete polling and persistence comparison. Include the following
prerequisites in order if they have not already been integrated.

1. `ef615aeec` and `91c539761` introduced [direct workflow polling](worker-dlq-poll.md).
   [Run 53296283882](https://github.com/auenkr/temporal-rs/actions/runs/53296283882/job/165051744852) passed.
2. `2788c16e9` and `c4d843332` introduced [direct activity polling](worker-dlq-activity-poll.md).
   [Run 53310526477](https://github.com/auenkr/temporal-rs/actions/runs/53310526477/job/165096437804) passed.
3. If both prerequisites are present, integrate just the range after
   `c4d843332a99469ebc91e20a16005ce0411bdddf` through the persistence branch tip.

## Boundaries

The [Actions comparison](../../.github/workflows/worker-dlq-activities.yml)
uses the pinned Go server `6f1263af4e13f70502187053004d4680d582e043`.
The [fixture](../../evals/worker-dlq/server_test.go.inc) creates fresh
History DLQs via the SQL QueueV2 store and HistoryTaskQueueManager in the
job's PostgreSQL and MySQL containers. Only `queues` and `queue_messages`
from each pinned Temporal schema are required. The synthetic category 3
replication tasks go through EnqueueTask and the production serializer.
A distinct source cluster isolates each order and operation. A second
target with that same source holds two guard messages.

A loopback gRPC service exposes GetDLQTasks and DeleteDLQTasks through the
pinned History API implementations. The fixture rejects a mismatched key,
range, page size or cursor. The Go and Rust children poll and answer tasks
directly and use generated History clients. A single owner runs in a fresh
process for each attempt. Workflow and retry state live in temporaltest's
ephemeral SQLite database. Only the DLQs use Temporal SQL persistence.

[Destination checks](../../evals/worker-dlq/destination.py) read committed
SQL rows independently after History replies. The first two delete replies
are discarded in the client fixture after observing the commit. The
synthetic Admin destination checks each serialized task against its seeded
bytes before recording compact effect IDs and losing selected replies.
It never submits real replication work. The original journal and standalone
handler controls still use synthetic storage. The server cases compare
against their normalized traces. They additionally check the actual second
page token after deletion, the complete surviving payload and both guard
payloads via ReadRawTasks.

This does not cover a full History service process, real Admin dispatch,
concurrent queue owners, production authentication or routing, process kills,
or shared selectors. No live queue or production activation is needed.

## Evidence

[Job 165105509307](https://github.com/auenkr/temporal-rs/actions/runs/53313423694/job/165105509307)
passed at `3b04195a8fb223183c3b3e9c14a91b3f42c57d47`. The
[artifact](https://github.com/auenkr/temporal-rs/actions/runs/53313423694/artifacts/18471844599)
contains the seed records, eight histories, server observations, per-order
traces and the formatting patch applied before compilation.

Both starting languages passed merge and purge on both engines. Across
52 attempts the server scheduled 24 retries and recorded 28 successful
activity completions. All eight pairs of cold queries matched. Each merge
read IDs 0 through 2, then 3 and 4, returned delete counts 3, 0, 0, 1 and
left ID 4. Each purge returned counts 3, 0, 0 and left ID 3. Both sibling
messages survived in each case. The synthetic Admin recorded ten writes
per merge and none per purge. No production difference was observed.
