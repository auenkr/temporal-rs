# Cassandra execution store handoff

Base 9e8ed45b9, Go 6f1263af4e13f70502187053004d4680d582e043. Dispatch
matching-cassandra-cluster.yml with shards=true. The workflow installs
the pinned schema in a disposable Cassandra 4.1 keyspace and runs the
shard regression before execution handoff. Only one writer runs at a
time. No History processes or shared pollers are involved.

## Write and read boundaries

Go common/persistence/cassandra/execution_store.go appends history
before the execution CAS. New branches log tree and node together.
Existing branch retries upsert the same node and transaction ID.
Cassandra uses the positive transaction ID and descending clustering.
A rejected range or record version can leave a node without publishing
the corresponding mutable state. Never assume the node proves success.

The execution partition is shard_id. Type 1 uses task ID -10 and the
2000-01-01 UTC timestamp. The permanent workflow row has run ID
30000000-0000-f000-f000-000000000001. A logged conditional batch covers
that pointer when applicable, concrete state and its collections,
checksum, tasks and the shard range self-write. Reuse checks completed
state, previous run ID and last write version together. An ordinary
mutation checks the previous record version, or next event ID for legacy
version zero. Conflict extraction uses the LWT result in Go priority
order. A later read could report another writer's values. A stale
pointer delete is an idempotent no-op.

[First run](https://github.com/auenkr/temporal-rs/actions/runs/53151209167)
exposed Cassandra's rejection of markers inside a collection literal.
Bind buffered events as a whole list of frozen serialized_event_batch
values using the selected keyspace, including version 0 and encoding.
[Corrected run](https://github.com/auenkr/temporal-rs/actions/runs/53152092960)
passed at b6a1d228badc0c4dcde6bd1c954b27005307910b. Go created A, Rust
updated and closed it, then reused the workflow ID for B. Go closed B.
Both rejected stale range and record versions. The test checks surviving
history, no stale tasks, duplicate creation, map and buffer changes,
conditional pointer deletion, retry and cleanup. Execution info and state
use protobuf messages. Event batches, tree data, tasks and secondary map
values are opaque store fixtures. This does not test workflow replay.

## Remaining inventory

* ExecutionStore exposes create, update, get, get current, delete both
  records, list concrete executions, add/get/complete/range complete
  tasks, append/read/delete nodes, fork/delete branches and both tree
  lookups. The live comparison focuses on workflow archetype rows,
  ordinary current updates and transfer tasks. The other projections,
  generic categories, bypass and ignore modes, legacy rows, branch forks,
  reverse scans and cross-driver paging need independent coverage.
* SetWorkflowExecution and ConflictResolveWorkflowExecution remain
  Unimplemented. They require full collection replacement, including
  clearing absent entries, and reset/current/new run fencing. The Rust
  reset publication extension still rejects calls. Non-workflow pointer
  keys and split CHASM nodes are unsupported. The manager cannot yet
  round-trip Cassandra's packed CHASM node format.
* Replication DLQ put, get, delete, range delete and empty checks remain
  Unimplemented. These use source-cluster keys separate from task rows.
* QueueV2 remains unavailable. Pinned queue_v2_store.go requires create,
  enqueue, read, range delete and list. Creation and insertion use IF NOT
  EXISTS. Enqueue races after reading the largest partition ID. Range
  deletion precedes the metadata version CAS, so test interruption
  between those writes. Listing uses filtered paging capped at ten
  round trips. Legacy namespace replication is a different store.
* Keep the Matching-only startup guard. This fixture does not certify
  a History service, multi-node consistency, ambiguous transport errors,
  manager-level mutation serialization or service failover.

## Expanded verification

[Actions 53153077709](https://github.com/auenkr/temporal-rs/actions/runs/53153077709)
passed at 99923ff0d855e3ee2534651eb39faae9cd9c9fd8, including the shard
regression, Go and Rust formatting checks, example Clippy and server
library check. Rust's execution manager deserialized the Go-closed B.
After cleanup Rust created C and tried Continue-As-New to D with a
stale record version. The pointer remained at C with no D execution
or timer. Retry published both runs and one scheduled task. Go verified
the continued status, versions, history and exact timer millisecond.
Rust resumed C's history with a one-node page, completed the timer and
removed the remaining runs and branches. Go confirmed that the four
runs, current pointer, history nodes, transfers and timer were gone and
that the shard still belonged to range 7.

## Snapshot replacement and conflict resolution follow-up

[Actions 53154112888](https://github.com/auenkr/temporal-rs/actions/runs/53154112888)
passed on af3e35f89f3bdac43312fdc3d9e13f7d97654502, with runner formatting
subsequently applied. This supersedes the SetWorkflowExecution, conflict
resolution and packed CHASM limitations above for workflow archetypes.
Canonical nested protobuf metadata bytes travel unchanged inside the
packed node. The manager can now read the packed Go representation.
This does not implement separate CHASM archetype keys or service logic.

Go set current D with all collections populated. Rust rejected a stale
range, replaced D at the right version, rejected replay and checked the
omitted collections disappeared. Go read back the packed replacement.
Go and Rust each reset non-current C with bypass, preserving D. Bypass
checks current separately as Go does. It cannot guarantee serialization
against an unrelated concurrent pointer change. The multi-run request
used C as reset, D as current mutation and E as new. With stale D the
LWT left both stored states, four tasks and the pointer intact and E
absent. Independently appended nodes were visible on all three branches.
Retry at the valid D version published all three state changes, including
the CHASM deletion and upsert. Replay rejected the changed pointer.
Go verified the new pointer, versions, task IDs and payloads 1 through 7,
history transaction IDs and bytes on C/D/E, and subsequent cleanup.
The shard and original execution comparisons also passed. The Rust-only
reset signal publication extension remains unsupported.

## Replication DLQ and QueueV2 follow-up

[Actions 53155652104](https://github.com/auenkr/temporal-rs/actions/runs/53155652104)
passed at 556d7aaf81b22a28245ea76cd8060d2e0fb5183d. The branch includes
the runner-formatted sources. The dispatch remains shards=true. The run
repeated shard ownership, execution, snapshot and conflict checks before
TestCassandraQueues on the same isolated Cassandra 4.1 service. Clippy
with warnings denied and the server library check passed.

This supersedes the queue gaps above. Replication DLQ put, get, point
delete, range delete and empty probes use executions type 5, reserved
namespace/run UUIDs and the source cluster as workflow ID. Reads and
range deletes are half open. Go's existence query checks the lower
bound alone. Go wrote 10 through 12. Rust consumed a Go paging state,
wrote 13 twice for two sources and deleted [10,12) for east. Go resumed
the Rust token and decoded 12 and 13. Deletes in east left west intact.
Rust verified the upper-bound distinction before deleting west.

QueueV2 uses separate queues and queue_messages tables. All five trait
methods are wired. Read tokens are prefixed protobufs, including the
single zero byte for ID zero. Listing uses native CQL paging state and
the ten-page cap on filtered reads. Each token kind passed Go to Rust
to Go. The fixture checked create conflicts, type isolation, no-op and
repeated range deletion, metadata counts and retained high-water IDs.
After Go deleted through the end, enqueue resumed at 4. Rust logically
deleted 4, verified an empty read and enqueued 5. Go read only 5.

Queue metadata updates are version conditional and separate from physical
deletion. Simultaneous enqueues, interruption after the tombstone and a
lost metadata CAS reply remain untested. Rust refuses destructive updates
to metadata with unknown fields. This run used one replica and sequential
writers. No replication runtime, CHASM service or startup change is implied.
Keep the Matching-only process restriction pending service-level evidence.
