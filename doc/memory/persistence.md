# Persistence

Crate: `rust/crates/temporal-persistence`. Go source: `go/common/persistence`.

## Status

"Tested" means: Go's own suites pass against the Rust store on GitHub Actions, including the mixed
modes described under [Tests](#tests).

| Entity | PostgreSQL | MySQL | SQLite | Cassandra |
|---|---|---|---|---|
| Shard | tested | tested | tested | not ported |
| Executions, current executions, history tasks, replication DLQ | tested | tested | tested | not ported |
| History nodes and branches | tested | tested | tested | not ported |
| Matching tasks v1 and v2 (fairness) | tested | tested | tested | not ported |
| Task queue user data | tested | tested | tested | not ported |
| Namespace metadata | tested | tested | tested | not ported |
| Cluster metadata and membership | tested | tested | tested | not ported |
| Queue v1 (namespace replication) | tested | tested | tested | not ported |
| Queue v2 (history task DLQ) | tested | tested | tested | not ported |
| Nexus endpoints | tested | tested | tested | not ported |
| Visibility | tested | tested | tested | not applicable |

The manager layer (`src/manager`, `src/serialization`, `src/version_history.rs`) is ported and tested on
the three SQL databases, see `TestRustManagers`. Not run: the tests of Go's history task queue manager that
use a failing store or call blob deserialization directly.

`TestRustTaskQueueKeys` shows that Go and Rust put a task queue into the same row (farm hash).

Not ported: Cassandra. Visibility in Elasticsearch and OpenSearch is on the branch `wip/m3-elasticsearch`;
until it lands, a server with such a store fails at start.

## Design

- `store.rs` has the traits of `persistence_interface.go`. They work on opaque blobs, so unknown
  protobuf fields are kept. `types.rs` has the requests and responses.
- One implementation serves three SQL dialects. `sql/db.rs` hides the dialect: placeholders are
  written `?` and converted, and `Tx::finish` commits or rolls back.
- Never use the pool while a transaction is open. SQLite has one connection and would deadlock.
- An untyped error that leaves a transaction becomes `Unavailable`, like Go's `txExecute`.
- Lock order, row lock modes and transaction boundaries are those of Go, because both sides contend for
  the same rows. Check them against Go when changing a statement.
- `queue_v2` metadata is a protobuf that the store itself modifies. If it contains unknown fields the
  store refuses to rewrite it.

## Managers

- Each manager is a struct over `Arc<dyn XStore>`. Every operation goes through `Calls::run`, which retries
  (50 ms, factor 2, 2 attempts, on `Unavailable` and `DataLoss`) and calls the `Interceptor`.
- `ClientInterceptor` has Go's rate limits, metrics and health signals. It takes the caller from
  `temporal_common::headers::scope`, so run requests in their scope, and start tasks with `scope::spawn`.
- A call that is dropped before it ends (timeout, cancellation) is recorded as `context.Canceled` and
  counts as unhealthy. Go distinguishes a passed deadline; a dropped future cannot.
- Latency quantiles are exact, Go estimates them with t-digests.
- Tasks are passed in and out serialized (`HistoryTasks`): the history service owns the task types.
- Errors convert to `ServiceError` with `From`. Types of Go's persistence package become `Unknown`, as in
  Go. The history service must convert those first, like `convertError` in `go/service/history/handler.go`.
- `NamespaceReplicationQueue::publish_to_dlq` returns the real message ID. Go returns 1 for the first
  message, whose ID is 0, and passes the real one through the context.
- `DlqMetricsEmitter` takes a closure that tells whether this host owns the key `"1"` in the history ring,
  so that this crate does not depend on membership. The history service must run it.
- `ManagerFactory::new` takes the metrics handler as its fifth argument; the replication queue gauges use it.
- `serialization::count_conflicts_in` must be called once at startup, with the server's metrics handler.
- The visibility manager trait is in its own crate, `temporal-persistence-visibility-manager`, without
  implementations, to avoid a dependency cycle with search attributes.

### Unknown fields

prost drops fields that it does not know; Go keeps them. Whatever is read to be written back must stay in
`Stored<T>`, which puts them back in `to_blob`.

- Never write back the result of `into_message()` or `decode()`: it erases what a newer server wrote.
- Unknown fields of a singular message or map value stay with the field or key, also if it was replaced.
- In repeated fields the unknown fields follow the element, see below. A change that cannot be attributed
  makes `to_blob` fail with `UnknownFieldsConflict`.
- `Stored::encoded_len()` counts unknown fields, like `proto.Size`. `Message::encoded_len` does not.
- JSON blobs must be canonical protobuf JSON without unknown fields. `TEMPORAL_TEST_DATA_ENCODING` is not
  supported.
- prost omits default keys and values in map entries and Go writes them, so sizes can differ by a few bytes.

#### Elements of repeated fields

`IDENTITIES` in `serialization/unknown.rs` lists the element type of every repeated message field in a
persisted record; a unit test fails if a new one is missing. Unchanged elements are matched first, in any
order. Then, by type:

| Elements | How Go changes them | If changed in Rust |
|---|---|---|
| `VersionHistoryItem` | the last one grows with every event; new ones are appended | found by version |
| `VersionHistory` | items change, histories are appended | found by branch token |
| `VersionedTransition` | the last one is replaced in every transaction; the list moves between `transition_history` and `previous_transition_history` | found by failover version, also in the other field |
| `StateMachineTimerGroup` | tasks and `scheduled` change | found by deadline |
| CHASM `Task` | `physical_task_status` changes, invalid ones are removed | found by versioned transition and offset |
| `SubqueueInfo` | ack levels and counts change constantly | found by key |
| `CompatibleVersionSet`, `BuildId` | state and default time change, sets are merged | found by first set ID, by ID |
| `AssignmentRule`, `RedirectRule` | only `delete_timestamp` changes | found by rule and creation time |
| `DeploymentVersionData` | routing changes | found by version |
| `ResetPointInfo` | `expire_time` is set, old ones are dropped | found by run, build ID and checksum |
| queue scopes, ranges, predicates and groups, fairness key counts | built again for every write | dropped, as in Go |
| branch ancestors, tombstones, limiter references, failover history, payloads, links, and the rest | never changed in place, only added and removed | dropped with the old element |

- A removed element takes its unknown fields with it. Added elements have none.
- `UnknownFieldsConflict` remains for two cases: several changed elements have the key of the old one, or the
  type has no entry in `IDENTITIES`. No current Go code path is known to cause the first.
- The error is logged with message type and field path and counted in `persistence_unknown_fields_conflicts`
  (not a Go metric). Servers must call `serialization::count_conflicts_in(handler)` once at startup.
- Managers do not retry it, and as a `ServiceError` it is `FailedPrecondition`, which clients do not retry.
  Queue executors in the history service must treat it as terminal (DLQ), or they repeat the task forever.

### Conditional updates

- Namespace: call `get_metadata()` first, then `get_namespace`, and pass the version from `get_metadata()` as
  `notification_version` to `update_namespace`. The version in the namespace's own row is that of its last
  change and is not the expected version. A conflict is reported as `Unavailable`, as in Go.
- Cluster metadata: `save_cluster_metadata` takes the version that was read, and returns false if an
  immutable field would change.
- Nexus endpoints: a version conflict that leaves the transaction is `Unavailable`.
- Workflows: `db_record_version` is the version read plus one; `range_id` is that of the shard. The history
  size in the request is increased only if the write succeeds.

### Namespace and cluster metadata for `temporal-namespace`

Implemented in `temporal-namespace-store`.

| Trait method | Manager call |
|---|---|
| `get_namespace(lookup)` | `MetadataManager::get_namespace`, with exactly one of `id` and `name`; a missing row is `NamespaceNotFound` |
| `list_namespaces(size, token)` | `MetadataManager::list_namespaces(&PageRequest, true)`; the token is empty after the last page |
| `list_cluster_metadata` | `ClusterMetadataManager::list_cluster_metadata(&PageRequest)` |

Convert errors with `ServiceError::from`. Only a missing row (`PersistenceError::NamespaceNotFound`) becomes
`NamespaceNotFound`; every other failure keeps its own kind. Never map more to it: the registry remembers
"not found", and mutable state chooses a retention by it. The test is in `manager/metadata.rs`.

## Differences from Go

Behaviour that differs on purpose:

- `ListClusterMetadata` selects `cluster_name`. Go does not, so its page token always restarts.
- `enqueue_message_to_dlq` returns the inserted ID. Go returns 1 for the first message, whose ID is 0.
- `update_dlq_ack_level` uses the caller's version. Go's SQL store always uses 0, so only its first
  update succeeds.
- `GetTasks` v2 selects `pass`. Go's query omits it, so Go refuses its own next page token.
- Nexus endpoint and user data lists always have an `ORDER BY`.
- `list_task_queue` rejects a page size of 0 or less; Go panics. `create_tasks` without tasks skips the
  `INSERT`.
- `GetHistoryTreeContainingBranch` returns query errors; Go ignores them.
- `execution_state` is written with the caller's bytes; Go re-encodes it.
- A new branch without tree info, and invalid UUIDs, return errors; Go panics.
- A CHASM node with NULL data is read as `None`; Go returns an empty blob.
- An encoding other than Proto3 and Json is an error on read. Go can write others, for example -1.
- Managers return errors where Go panics: empty workflow event batches, version histories, a cycle of
  history nodes, page tokens out of range.
- CHASM nodes in Cassandra's single-blob format are `Unimplemented`.

Configuration (`sql/config.rs`):

- Not supported, and refused: `passwordCommand`; connect attributes that sqlx has no equivalent for;
  MySQL `serverName` that differs from the host when the certificate is verified.
- `maxConns` 0 (unlimited in Go) becomes 1000. sqlx has no `maxIdleConns`, so `connect_limited` closes a
  connection that is returned while that many are idle (0 means 2, as in Go). Without it a process kept
  the connections of each burst for 10 minutes, and in Go's functional tests PostgreSQL then refused
  connections to other services ("too many clients already"). SQLite pools have no such limit.
- PostgreSQL `require` with a CA file verifies the CA, like libpq.
- SQLite in memory, or with `setup=true`, installs the schema from `go/schema`.

## Visibility

Crate `temporal-persistence-visibility`; the SQL parser of Go's query language is `temporal-sqlparser`.
Services call `new_manager`, which also makes the pair of managers for dual writes. The caller passes the
search attribute types and mappers, the namespaces and the CHASM registry (`store::ChasmRegistry`; the
adapter to the real registry is missing). `chasm_visibility_manager.go` is not ported, it belongs to CHASM.

Differences from Go:

- A query with `UNION` fails with `InvalidArgument`. Go has a nil pointer panic, reported as `Internal`.
- Integers in search attributes are read exactly. Go reads JSON numbers as floating point and loses
  precision above 2^53.
- One `Manager` has the rate limits, metrics and logs of Go's three wrappers.
- With dual writes the first error is returned and the other one is logged.
- Shadow reads run for at most 30 seconds.

Page tokens contain the time of the first page (`QueryTime`), which is what `NOW()` means on later pages.
Both implementations read tokens of the other.

## Tests

Workflow `.github/workflows/persistence.yml`, one job per database. The lock workflow does not start it:
after a commit by the bot run `gh workflow run persistence.yml --ref <branch>`.

`rust/crates/temporal-persistence-interop` is a server that exposes the Rust stores on a Unix socket as
JSON. Its `go/` directory has a Go `DataStoreFactory` that calls it, and tests that `run.sh` adds to
`go/common/persistence/tests` with `go test -overlay`, so `go/` is not modified. Schemas are installed by
Go's test helpers from `go/schema`.

- `TestRustStores` and `TestRustManagers` run Go's suites through Go's managers. Each suite runs four
  times: all calls to Rust; writes to Go and reads to Rust; the reverse; a random side for every call.
- `TestRustContention` lets four Go and four Rust writers compete for a shard range ID, a task queue lease
  (v1 and v2), the creation of a workflow and the update of a workflow. Each of 50 rounds must have exactly
  one winner and seven accepted conflicts. For creation, check each winner separately on a fresh key.
  The other tests still require both sides to win races.
- `TestRustNamespaceRegistry` and `TestRustClusterMetadata` compare the caches of `temporal-namespace` with
  Go's after writes by Go. `TestRustSearchAttributes` does so for custom search attributes, in both directions.
- When two writers create the same workflow and neither saw a current execution, the loser gets
  `Unavailable` with the database's duplicate key error. This is Go's behaviour; Rust copies it.

- `TestRustVisibility` runs Go's visibility suite with each routing. `TestRustVisibilityQueries` sends about
  170 queries, valid and invalid, to both managers and compares all pages, counts and errors.

Skipped, with reasons:

- `TestListConcreteExecutions`: Go's SQL stores do not implement it.
- `TestRenameNamespaceCassandra`: Cassandra only.
- `QueueV2/InvalidEncodingFor*` (two subtests): they write encoding -1, which the Rust types cannot hold.
  `TestRustUnknownEncoding` covers reading it.
- Not run: `sql/sqlplugin/tests`, the closed connection, SQLite driver and query plan tests. They test Go's
  plugin layer, which has no Rust counterpart.

### Contention start timing

MySQL job 159499007460 had one successful CreateWorkflow writer per round,
but Go won all 50. In seven preceding MySQL jobs Rust won only 22 of 350
create rounds. The Rust bridge encodes a workflow snapshot as JSON and makes
an extra process round trip. With four independent uniform Go delays from
zero to five milliseconds, the expected earliest start was only one millisecond.

Wait for all eight writers at the barrier. Keep 25 simultaneous rounds and
cycle the other 25 through one to five milliseconds of delay shared by all
four Go writers. Log Rust wins for both groups separately. This exercises
both winner paths and is not a throughput benchmark. Keep the one-winner,
expected loser errors and positive win count checks on each backend.

### CreateWorkflow contention timing

The MySQL job 159668373342 on 7ce4c79b reported 50 Go wins, no Rust wins and no per-round error. The isolated probe af814302 ran three repetitions per store in Actions 51659300794. Each repetition ran 25 simultaneous and 25 staggered races plus two ordered controls. The controls passed on MySQL, PostgreSQL and SQLite. The probe is separate from the shared harness.

In MySQL job 159684390388, Rust won 6/75 simultaneous races and 15/75 staggered races. The backend that first called the current-row lock won 145/150 races. Across the three simultaneous sets, median client start to store entry was 7.23–7.32 ms for Rust and 6.29–6.49 ms for Go. Rust socket write through read took 0.21–0.27 ms and parsing about 0.10 ms. Median history append was 8.01–8.59 ms for Rust and 3.15–4.02 ms for Go. Transaction begin through shard locking took 1.18–2.00 ms and 0.46–0.53 ms respectively. Median difference between the first lock calls in each race was 4.51–8.13 ms, Rust later. These are runner observations, not thresholds. They explain why the 1–5 ms stagger cannot guarantee winner distribution.

Keep the fifty races, winner counts and accepted conflict checks. For creation only, independently verify each backend can commit first and reject all seven remaining writers. Each control has its own workflow ID. Its outcome is excluded from race counts.
