# Scoped sharded migration user-data seed

Base 8233a16b6. At Go 6f1263af4e13f70502187053004d4680d582e043,
service/worker/migration/sharded_parent_workflow.go reads namespace and
target metadata locally, counts on first run and starts the task-queue
user-data child. Count is already bound. The child calls
ShardedSeedReplicationQueueWithUserDataEntries, implemented by the embedded
activities.go method. The child's completion signal remains workflow work.

The Rust service requires TEMPORAL_WORKER_MIGRATION_SEED_NAMESPACE to match
the isolated evals-migration- global namespace and requires scoped target
metadata. It accepts only the disposable temporal_glive_rust PostgreSQL store
on loopback without connection attributes and requires global namespaces off.
The activity writes to the local namespace replication queue. No replication
consumer, remote client, workflow or shared poller is enabled by this switch.
Only the sharded name is admitted on default and sharded queues.

The provider uses DescribeNamespace, TaskManager and NamespaceReplicationQueue.
It limits page requests with the Go defaults of 20 rows and one page per
second. The fixture rejects negative values and page sizes or RPS over 1000.
Heartbeats carry a base64 page token and the current zero-based index before
publish. A retry may repeat that entry. This is at-least-once delivery.

The focused comparison uses real Go peers and separate disposable PostgreSQL
databases. It checks the activity input, owner, attempt, linked terminal
history and non-retryable empty-namespace failure. A successful default call
uses Go defaults. A sharded call uses page size two and five pages per second.
Each must append three ordered namespace replication protobufs with the
expected namespace ID, queue name, clock, type and visibility timestamp.
Foreign namespace data must stay out. Rust also rejects cross-namespace
requests. Rejected calls must append nothing.

Remaining dependencies include the sharded parent and child workflow pollers,
local activity dispatch for metadata, child completion signals, ShardedReplicateBatch
with History injection, remote Admin verification, shard release signals,
and remote delivery verification. The initial comparison does
not exercise remote delivery, queue consumption or production authorization.

[Actions 53039828033](https://github.com/auenkr/temporal-rs/actions/runs/53039828033)
passed at 8436d1521. [Artifact 18359579309](https://github.com/auenkr/temporal-rs/actions/runs/53039828033/artifacts/18359579309)
contains matching 43-row traces, histories and six verified queue messages
per owner. Both routes returned InvalidArgument with "namespace is required"
for empty input. The two additional Rust cross-namespace checks passed.
The manual trigger is restored and the runner formatting patch is retained.

## Interrupted publication and lost commit acknowledgement

From ef20cad70 the focused fixture runs Go to Go as a control and both
mixed directions on the same isolated namespace and disposable database.
An Actions-only overlay selects the isolated SDK client for the Go Worker
manager during handoffs. The migration provider, SDK, queue and SQL code
remain pinned. Each attempt runs in a separately verified server process.
Go Frontend, History, Matching and the SDK workflow driver remain up.

The five ordered entries use two rows per page and one page per second.
An AFTER INSERT trigger marks the fourth queue message. A loopback relay
withholds the marked PostgreSQL INSERT completion before commit or the
COMMIT completion after durability. Wait until History reports page token
B and index 1 for attempt one, then kill and reap that Worker. Inspect
committed rows before admitting any retry. Start the replacement only once
History schedules attempt two for heartbeat timeout. Decode each message
and verify IDs, namespace, type, queue, clock and visibility timestamp.

[Actions 53041265763](https://github.com/auenkr/temporal-rs/actions/runs/53041265763)
passed at e2c553547 against 6f1263af4e13f70502187053004d4680d582e043.
[Artifact 18360379416](https://github.com/auenkr/temporal-rs/actions/runs/53041265763/artifacts/18360379416)
contains the overlay, process logs, saved heartbeat details, histories,
queue protobufs, runner formatting and rust/recovery.trace.

| First and replacement Workers | Before commit | Lost COMMIT acknowledgement |
| --- | --- | --- |
| Go to Go | ABC → ABCDE | ABCD → ABCDDE |
| Go to Rust | ABC → ABCDE | ABCD → ABCDDE |
| Rust to Go | ABC → ABCDE | ABCD → ABCDDE |

Every recovery resumed at D with no omissions. Each lost reply produced a
second D with a distinct, consecutive queue message ID. The persisted index
is inclusive. Advancing it past D before publish could lose the uncommitted
entry. No scoped provider correction was indicated.

This establishes at-least-once behavior at this checkpoint with a fixed
source set. One duplicate is not a general upper bound. Older throttled
heartbeats or repeated crashes may replay more entries. Concurrent source
changes, remote consumption, deduplication and end-to-end effects remain
unverified. The fixture never enables shared Rust polling.
