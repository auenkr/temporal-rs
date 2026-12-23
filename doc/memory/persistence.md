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
| Visibility | not ported | not ported | not ported | not applicable |

The manager layer (`src/manager`, `src/serialization`, `src/version_history.rs`) is ported but not tested
yet.

Not ported: all visibility stores including Elasticsearch, Cassandra.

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
- The visibility manager trait is in its own crate, `temporal-persistence-visibility-manager`, without
  implementations, to avoid a dependency cycle with search attributes.

### Unknown fields

prost drops fields that it does not know; Go keeps them. Whatever is read to be written back must stay in
`Stored<T>`, which puts them back in `to_blob`.

- Never write back the result of `into_message()` or `decode()`: it erases what a newer server wrote.
- Unknown fields of a singular message or map value stay with the field or key, also if it was replaced.
- An element of a repeated field that has unknown fields must stay unchanged, otherwise `to_blob` fails.
- `Stored::encoded_len()` counts unknown fields, like `proto.Size`. `Message::encoded_len` does not.
- JSON blobs must be canonical protobuf JSON without unknown fields. `TEMPORAL_TEST_DATA_ENCODING` is not
  supported.
- prost omits default keys and values in map entries and Go writes them, so sizes can differ by a few bytes.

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

| Trait method | Manager call |
|---|---|
| `get_namespace(lookup)` | `MetadataManager::get_namespace`, with exactly one of `id` and `name`; a missing row is `NamespaceNotFound` |
| `list_namespaces(size, token)` | `MetadataManager::list_namespaces(&PageRequest, true)`; the token is empty after the last page |
| `list_cluster_metadata` | `ClusterMetadataManager::list_cluster_metadata(&PageRequest)` |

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
- `maxIdleConns` is ignored, sqlx has no equivalent. `maxConns` 0 (unlimited in Go) becomes 1000.
- PostgreSQL `require` with a CA file verifies the CA, like libpq.
- SQLite in memory, or with `setup=true`, installs the schema from `go/schema`.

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
  one winner, and both sides must win some rounds.
- When two writers create the same workflow and neither saw a current execution, the loser gets
  `Unavailable` with the database's duplicate key error. This is Go's behaviour; Rust copies it.

Skipped, with reasons:

- `TestListConcreteExecutions`: Go's SQL stores do not implement it.
- `TestRenameNamespaceCassandra`: Cassandra only.
- `QueueV2/InvalidEncodingFor*` (two subtests): they write encoding -1, which the Rust types cannot hold.
  `TestRustUnknownEncoding` covers reading it.
- Not run: `sql/sqlplugin/tests`, the closed connection, SQLite driver and query plan tests. They test Go's
  plugin layer, which has no Rust counterpart.
