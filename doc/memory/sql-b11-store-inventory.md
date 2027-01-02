# Batch 11 SQL store inventory and task queue version fences

Base 52050a59d6000f02494306739e541dd0c78eb695 includes the preceding
SQL deltas. The pinned Go server is 6f1263af4e13f70502187053004d4680d582e043.
I compared the Go persistence interfaces and SQL factory with Rust store
traits, SQL factory and implementations for MySQL and PostgreSQL. This is
a source inventory. Only the cases below received new live coverage.

| Store | Operations accounted for | Transaction boundary or remaining difference |
| --- | --- | --- |
| Shard | Get or create, update, assert ownership | Duplicate creation rereads the winner. Updates use a write lock and ownership checks use a read lock. |
| Task and fair task | Queue CRUD and list, create/get/complete tasks, user data get/update/list, build-ID lookup and count | Task inserts and the lease check share a transaction. Conditional fair completion locks the lease. The Rust fair reader selects pass, which the pinned Go query can omit. Missing pass tokens remain invalid. |
| Namespace | Create, get, update, rename, delete by ID/name, list, get metadata | Metadata version and row changes commit together on create/update. Deletes are separate operations. |
| Cluster | Metadata list/get/save/delete and membership get/upsert/prune | Save locks and checks the stored version before writing. |
| Execution | Workflow create/update/set/conflict resolution, current and concrete reads/deletes, task operations, replication DLQ and history node/tree operations | Check shard and execution fences before committing mutable state and tasks. Ordinary history appends can commit separately. Both SQL stores return Unimplemented for ListConcreteExecutions. Rust propagates failed tree reads to avoid treating shared branches as absent. |
| Queue and QueueV2 | Legacy init, enqueue/read/delete/ack and DLQ counterparts, V2 create/list/enqueue/read/range delete | V2 range deletion and metadata advancement share a transaction. Rust refuses a rewrite that would discard unknown metadata fields. |
| Nexus | Create or update, delete, get, list | Writers advance the table version and change the endpoint in one transaction. |

No missing Go SQL operation surfaced at the store interface level.
This does not establish parity for every dialect, error or page token.
In particular, namespace notification, cluster metadata and Nexus table
and endpoint version increments still warrant separate boundary fixtures.
Do not infer that Go's unimplemented concrete listing supports scanning.

## Task queue user data

Both Go plugins bind request.Version+1 before the conditional UPDATE.
A stale MaxInt64 request can reach this expression against an ordinary
version 1 row. Rust's plain addition could panic with overflow checking
enabled before SQL could report the conflict. Explicit wrapping keeps the
same bound value as Go in all build profiles. It leaves version zero's
insert path and the exact previous-version predicate intact.

The Persistence workflow's sql_rollback selection uses disposable schema
fixtures. Go seeds four queues, two per implementation. The Rust ordered
batch writes the first queue and changes its build-ID mapping before the
second queue rejects MaxInt64. Go map order is unspecified. Check durable
rollback for both without assuming which queue Go visited first. Only the
stale entry is conflicting and neither is applied. Set the second rows to
MaxInt64, retry the batch, replay the stale version, then advance MinInt64
to MinInt64+1. At each barrier the pinned Go store reads both writers'
versions, payloads and old/new/final mappings. These opaque payloads test
the store boundary, not Matching's protobuf validation or RPC routing.

[Persistence 53145681380](https://github.com/auenkr/temporal-rs/actions/runs/53145681380)
passed on c7b6963330339bbaf0faea18dc4d0fb4056d900e. MySQL 8.4 and
PostgreSQL 17.5 each logged conflict, success, conflict, success across
the four barriers. Both verified all payloads, versions and mappings after
each step. The pre-fix overflow was identified by source inspection.

## Namespace, cluster metadata and Nexus version boundaries

The follow-up on 45142f316 preserves the task queue fix. At
661d4d3e7bcc441bb7c55998091ff806b0f9e2f5,
[Persistence sql_rollback 53146575269](https://github.com/auenkr/temporal-rs/actions/runs/53146575269)
passed MySQL 8.4 and PostgreSQL 17.5 including the prior user data regression.

Both pinned Go plugins compute the next signed value in the client before
binding SQL parameters. Rust now uses wrapping_add for namespace metadata,
cluster metadata, the Nexus table and individual endpoints. The old plain
increments could panic with overflow checks enabled. Source inspection
identified that risk. The run exercised the fixed code against live Go.

Go created the synthetic rows. The eval seeded MaxInt64 separately for
each implementation. Both advanced to MinInt64. The namespace row records
the notification version consumed by the write, one behind the metadata
counter. Cluster metadata stores the incremented version directly. A stale
Nexus endpoint with a valid table fence forced rollback of the preceding
table increment. Independent reads confirmed unchanged versions and bytes.
Stale namespace and cluster requests fail before mutation.

For each store the fixture held the serialization row until the disposable
database reported two waiting sessions, then released both implementations
at MinInt64. Exactly one write advanced the version. Both stale replays
returned Unavailable and preserved the winner's bytes. Fresh Rust and Go
writes advanced the row to MinInt64+3. Rust entered first and won all six
races. The test accepts either winner. A Go-first lock race was not observed.
The opaque payloads cover SQL store behavior only. Namespace consumer
ordering across wrap, manager validation, separate Nexus delete requests
and commit transport failures were outside this comparison.

### Go-first contention

[Persistence 53147295451](https://github.com/auenkr/temporal-rs/actions/runs/53147295451)
passed on 2581db6cee9cf6b67fd4ffca7800239dfd818e60. Hold the serialization
row, start Go, wait for exactly one blocked SQL session, start Rust and
wait for two before releasing. The isolated database has no other workload
during these gates. All three stores on both engines logged rustWon=false.
The eval requires Go success and Rust Unavailable, verifies the Go bytes
and one version increment, rejects both stale retries, then checks fresh
Rust and Go writes. This closes the missing winner order from 53146575269
without assuming elapsed time or measuring fairness.
