# Cassandra execution store handoff

> Startup is no longer limited to Matching, and the certification feature and
> environment variable described below were removed. See
> [History and Frontend startup](cassandra-startup.md) for what starts now. In
> `matching-cassandra-cluster.yml` the History tests are now selected with the
> `history` input (`none`, `single`, `ring`, `live`), not by branch name.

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

## Isolated History runtime certification, 2027-01-01

Branch `t3/appointy-cassandra-history-cert` includes reset ca1f5795a and queues
0ff4b1fe1. [Actions 53159702378](https://github.com/auenkr/temporal-rs/actions/runs/53159702378)
passed on caaf74f66d3c948f5c0526258d5d6badd9d31b63 against pinned Go
6f1263af4e13f70502187053004d4680d582e043. Dispatch
`matching-cassandra-cluster.yml` with `shards=true` on this branch. The job
installs the pinned Cassandra 4.1 schema in independent RF1 keyspaces for
store comparisons and runtime, plus PostgreSQL 16 visibility. No production data.

The default server still permits only Matching on Cassandra. The isolated
server binary needs the `cassandra-certification` feature and
`TEMPORAL_CASSANDRA_CERT=isolated` to launch a standalone Frontend or History.
The startup check restricts these roles to loopback Cassandra global_active,
four shards, and one loopback postgres12 visibility_active store. Worker and
combined roles remain guarded. Existing shard serialization and manager
wiring sufficed for this path. No schema, CHASM service or replication runtime
changes were needed.

`evals/cmd/evals/cassandra_history_test.go` launches actual server processes.
Go Frontend starts a workflow on Rust History and Matching. History exits
before Go takes over. Rust Frontend completes the original token on Go History,
signals and polls the second task. Go History and Rust Matching exit before
Rust History and Go Matching take over. The second token completes, a second
signal produces a third task via Go Matching, and Rust History closes the run.
The test compares complete history protobufs at events 3 and 7 across owners,
checks all 13 contiguous IDs and event types plus the result payload, and
compares the closed history again through Go Frontend. One poller, no overlap.
[First attempt](https://github.com/auenkr/temporal-rs/actions/runs/53157708246)
on 58f57b785 exposed a fixture error. Signal request IDs must be UUIDs for
Cassandra signal_requested. Go rejected the arbitrary string cert-signal.

TestShardHandoff, TestExecutionHandoff and TestCassandraQueues also passed.
Eight simultaneous Rust QueueV2 writers committed IDs 0 through 7. Seven
writers retried conditional conflicts, one twice. Go checked each payload.
The fixture recreates the durable interruption with a raw range tombstone
through 4, advances the metadata via Go through 1, and verifies a stale
version-0 CAS fails. Rust retries through 4 and repeats with zero further
deletions. Go verifies survivors and fresh Rust/Go IDs 8 and 9. This injects
the stored intermediate state, without killing a live driver mid-request.

Coverage is single-node and sequential for service replacement. Multi-node
quorum loss, partitions, ambiguous transport outcomes, unclean owner death,
production lifecycle breadth and other visibility backends remain unverified.

## Three-node History certification and interrupted QueueV2 publication

From 2937c25af, branch `t3/appointy-cassandra-history-rf3` passed
[Actions 53163666930](https://github.com/auenkr/temporal-rs/actions/runs/53163666930)
at 52d95fdc9b715170e539e307de1dd73a42e7272a. Dispatch
`matching-cassandra-cluster.yml` with `shards=true` on that branch.
Three disposable Cassandra 4.1 containers on one runner use one DC, RF3
SimpleStrategy and the pinned Go 6f1263af4e13f70502187053004d4680d582e043
schema. Only the first seed is published to loopback. Both outages killed
nodes 2 and 3, waited for one UN and two DN, then restarted the same data
directories and waited for three UN. PostgreSQL 16 supplied visibility.

* TestShardHandoff and TestExecutionHandoff passed the earlier ownership,
  stale range, conditional rollback, history and task assertions on RF3.
* TestCassandraQueues ran eight concurrent Rust writers. Go verified every
  payload exactly once at IDs 0–7. Seven writers retried, up to four times.
  Only the example build enables eval-queue-interrupt. A gate after the
  actual range tombstone paused Rust before the metadata CAS. Go observed
  IDs 5–7 and metadata version 0. The gate opened after quorum was lost.
  Go enqueue returned serviceerror.Unavailable (LOCAL_QUORUM) in 3.58 ms.
  Rust enqueue returned Unavailable (broken connection pool) in 1.27 ms.
  The Rust range call returned Unavailable in 22.57 s including the
  deliberate pause. The fixture bounds enqueue at 15 s and waits at most
  20 s for both Rust failures after the Go attempt. After restoration Go
  confirmed unchanged metadata and survivors. The same Rust session retried
  the delete (5 then 0), advanced version once and wrote ID 8. Go retried
  ID 9 and checked the entire suffix. No server receipt of the failed CAS
  or lost reply after a successful Paxos commit was established.
* TestCassandraHistoryCertification stopped Rust History with the first task
  outstanding, took the ring through a second outage, then started Go History.
  Go completed that token. Rust subsequently replaced Go and completed Go's
  token. Both history snapshots, all 13 event IDs/types, final payload and
  mixed Frontend/Matching checks passed. No owners overlapped. There was no
  active History owner during the outage.

[Initial run](https://github.com/auenkr/temporal-rs/actions/runs/53161999838)
at f0455c677 hit a LOCAL_SERIAL CAS timeout during the healthy enqueue race.
The runner now gives write and CAS contention 8 s. The test reconciles
uncertain writes using unique fixture payloads after all writers stop, then
checks exact multiplicity. The passing run exercised condition retries only.
This recovery depends on fixture-specific identities and is unsuitable as
a general enqueue retry policy. No production store divergence was confirmed.

Keep the certification feature and runtime opt-in. The ordinary server still
guards Cassandra startup outside Matching. Before relaxing that guard, verify
live History ownership through partitions and unclean exits, ambiguous
post-commit replies, independent hosts and failure domains, longer recovery,
and the intended role, visibility and configuration matrix. This single-runner
test does not establish multi-DC, Worker or combined-role support.

## Live RF3 History owner, uncertain signal writes and unclean exit

From e13b76d6a, dispatch `matching-cassandra-cluster.yml` with `shards=true`
on `t3/appointy-cassandra-history-rf3-live`. [Actions 53171381611](https://github.com/auenkr/temporal-rs/actions/runs/53171381611)
passed on 13b607c3e5907f698897f49f0d2bf0c79f484a8a with pinned Go
6f1263af4e13f70502187053004d4680d582e043. The shard, execution, interrupted
queue, typed timeout and live service tests passed. The server uses the same
isolated certification opt-in. Default startup permissions are unchanged.

[Baseline 53167181834](https://github.com/auenkr/temporal-rs/actions/runs/53167181834)
at 0b05bf43e exposed a mismatch despite successful recovery. Rust converted
a Cassandra conditional batch write timeout to Unavailable. Go returned
DeadlineExceeded. Execution batches now classify the driver's typed
WriteTimeout as persistence Timeout and keep Unavailable separate.
[Run 53169649846](https://github.com/auenkr/temporal-rs/actions/runs/53169649846)
at 8f3496740 hit Rust's outer 10 s shard timer. For the final live phase
only, set Cassandra write and CAS contention timeouts to 3 s on all nodes.
Both coordinators reported one response. Rust returned DeadlineExceeded
in 4.61 s and Go in 3.53 s, within the 12 s client deadline.

For each owner, freeze all three nodes while a worker holds its task token.
Observe the outgoing direct History signal RPC and check it stays pending,
kill two replicas and thaw the survivor. Confirm the owner stays alive
through loss and restoration. Read the execution at LOCAL_QUORUM before
and after. Both attempts left db_record_version, next_event_id, signal IDs
and buffered events unchanged. A timeout alone cannot establish this.
Retry with the same UUID, intercept a real successful reply at the gRPC
client boundary and return synthetic Unavailable. Quorum reads showed
versions 3 to 4 and 6 to 7 respectively, one buffered batch and the new
request ID. SIGKILL and wait for confirmed signal exit before launching
each replacement. Replay through Frontend with the same ID. Neither retry
changed the committed record. The held tokens completed across Rust to Go
and Go to Rust. All 13 event IDs and types, signal names, pre-handoff
histories and final result were preserved.

Limits include a single runner and DC, a caller-side lost response,
buffered workflow signals only and sequential ownership. This does not
prove an ambiguous Cassandra protocol reply, a crash during Paxos, or
availability during sustained partitions. Before general startup, cover
independent hosts, broader workflow mutations and recovery windows, and
the intended role, visibility and configuration matrix. Worker and
combined roles remain guarded.
