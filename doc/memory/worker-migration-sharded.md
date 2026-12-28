# Sharded force replication worker

Base `4e8c57f34`, Go `6f1263af4e13f70502187053004d4680d582e043`.
This is the child named `force-replication-sharded-worker` in
`go/service/worker/migration/sharded_workflow.go`. The sharded parent
depends on this child and the sharded task queue user data child.
Call `migration::sharded::register` only on a private registry. The global
service has no binding for either the workflow or its activities.

## Command and replay contract

The Actions overlay uses the user data fixture's loopback service. Pinned
Go receives full histories and schedules commands. The mock responds with
synthetic activity, signal and timer events. Each Rust task starts with a
fresh registry and run. The fixture compares ordered commands, activity
types, IDs, queues, all timeouts, retry policies, payload metadata and
decoded JSON. JSON object key order and whitespace are insignificant.
Signals and final results compare encoded payloads. Failed activities
compare the terminal message and cause message. Both replayers consume
the same closed histories.

- Listing starts at a nonempty binary token. Global SDK listing requests
  use protobuf JSON. Replication batches use plain JSON with shard keys,
  business IDs and tuples of run ID plus optional nonzero archetype.
- Streaming takes fuller shards first. During drain, hot shards precede
  small cold shards. Ties use shard ID. Business IDs sort lexically and
  runs keep arrival order. A released shard can move to another active
  batch. The old batch still consumes a slot until it finishes.
- The release case sends the old release twice around reassignment. An
  empty command list after the old completion proves that the newer owner
  still blocks the third batch. Parallel independent batches finish in
  reverse order. A continue-as-new suggestion stops listing after a full
  page and returns its exact next token only after draining.
- Progress targets the specific parent run. The fixture fires the minute
  timer while another batch remains active, checks two verified runs,
  acknowledges the signal and checks the replacement timer before the
  final result of three.

The mock never touches production queues or clusters. It does not measure
wall-clock retries, heartbeat resume, actual replication or visibility
writes, parent orchestration, cancellation, telemetry counters or live
worker replacement. Invalid child limits are rejected defensively. The
fixtures use valid parent-derived limits.

## Evidence

[Actions 52254616911](https://github.com/auenkr/temporal-rs/actions/runs/52254616911)
on `2f23ce6302d995f454aa32c23f7fae4ca16e76c8`, job 161593664135,
artifact 18032269311, passed 39 ordered command comparisons across 31
workflow tasks, eight closed histories on each replayer and focused Clippy
with warnings denied. The runner reported no rustfmt changes.

| Case | Tasks | Expected outcome |
|---|---:|---|
| empty | 2 | Zero verified and no token |
| list-failed | 2 | List failure and mock cause |
| batch-failed | 3 | Batch failure and mock cause |
| pages | 5 | Two pages, three verified, exhausted |
| checkpoint | 4 | Three verified and the exact next token |
| release | 6 | No command on release-3, three verified |
| progress | 6 | Signal count two, final count three |
| parallel | 3 | Two independent batches, two verified |

Run 52253754965 exposed a retry policy mismatch. The Go SDK serializes an
unset maximum interval as an explicit zero duration on list commands.
Preserve zero initial and maximum intervals for batch commands as well.
The comparison still requires the entire retry policy to match.

This adds the fourth isolated migration workflow out of nine. Shared
service registration remains at zero. The sharded parent can now be
compared separately using both child contracts.
