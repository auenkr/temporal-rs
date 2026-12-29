# Prior acknowledgments hide new Worker deliveries

**New work is affected.** The [Frontend comparison](frontend-dlq-prior-ack.md)
used the pinned Go allocator directly. Independently, [PostgreSQL job
160242436821](https://github.com/auenkr/temporal-rs/actions/runs/51831899562/job/160242436821)
at `008b8524f3a3ffacbc3334af0ebf5048cfe3d5ba` used the ordinary replication
Worker path and both Frontend readers. The fixture induced failures through
fresh namespace registrations. It did not supply the DLQ message IDs.
This audit checked the original job logs and source, so no new run was needed.

## Evidence from the PostgreSQL job

The [collision helper](https://github.com/auenkr/temporal-rs/blob/008b8524f3a3ffacbc3334af0ebf5048cfe3d5ba/evals/cmd/evals/namespace_replication.go#L201-L216)
registers a fresh UUID-based local name on standby and a conflicting
global namespace on active. In the [bounded purge cases](../../evals/cmd/evals/namespace_dlq.go#L392-L465)
the Admin purge through 1 left row 2. A Rust merge applied row 2, drained
the queue and left the DLQ acknowledgment at 1. The [restart comparison](../../evals/cmd/evals/namespace_dlq.go#L467-L540)
waited for source progress, replaced the standby Worker, registered a new
collision, restarted that Worker and registered another unique collision.

| Purge owner | Incoming Worker | Source acknowledged through, before each swap and at end | DLQ rows after first and second collision | Visible to each Frontend |
| --- | --- | --- | --- | --- |
| Rust | Go | 20 → 21 → 22 | 0 then 0,1 | 0 then 0 messages |
| Go | Rust | 25 → 26 → 27 | 0 then 0,1 | 0 then 0 messages |

Source progress and the destination DLQ acknowledgment are separate.
[Each check](../../evals/cmd/evals/namespace_dlq.go#L108-L139) compared physical
IDs and the persisted acknowledgment with both Frontends' returned names.
After freeing the conflicts another merge left both new namespaces unapplied
and both rows hidden. Only then did disposable cleanup restore the original
metadata. Both readers then returned the exact two new names and Rust merge
applied both. The Rust-first bounded merge control kept acknowledgment -1
and exposed both replacements immediately. See the [original comparison](m3-namespace-dlq-reuse.md).

## Allocation and read bounds

* Pinned [Go Worker](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/service/worker/replicator/replication_message_processor.go#L488-L509)
  calls [PublishToDLQ](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/persistence/namespace_replication_queue.go#L131-L155).
  [SQL enqueue](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/persistence/sql/queue.go#L163-L192)
  inserts the last ID plus one or -1 plus one on an empty queue. In the
  empty case the returned counter can be 1 for physical ID 0. The write
  observation records the inserted ID. Use physical rows to verify it.
* [Rust Worker](../../rust/crates/temporal-worker/src/replicator.rs#L466-L477)
  calls [publish_to_dlq](../../rust/crates/temporal-persistence/src/manager/replication_queue.rs#L127-L139).
  [SQL enqueue](../../rust/crates/temporal-persistence/src/sql/queue.rs#L268-L276)
  selects the DLQ type and [inserts and returns](../../rust/crates/temporal-persistence/src/sql/queue.rs#L71-L83)
  the selected ID plus one, defaulting the predecessor to -1.
* Both [Go PostgreSQL](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/persistence/sql/sqlplugin/postgresql/queue.go#L14-L18)
  and [Rust SQL](../../rust/crates/temporal-persistence/src/sql/queue.rs#L23-L39)
  use a queue-specific highest-row subquery. The outer locking query is
  not type-filtered. An empty subquery yields no matching row regardless
  of other queues. Neither allocator consults the saved acknowledgment.
  The second ID here is an observation, not a guarantee for other stores.
* [Go reads](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/namespace/nsreplication/dlq_message_handler.go#L43-L64)
  and [Rust reads](../../rust/crates/temporal-frontend/src/admin_handler/replication.rs#L153-L166)
  use the persisted acknowledgment as an exclusive lower bound. IDs 0 and
  1 therefore disappear from a fresh listing at acknowledgment 1.

The Go pin, Rust queue manager and allocator, Rust Admin reader and bounded
DLQ fixture match the earlier job at audit base `201509637`. Other Worker
cleanup and namespace execution code has evolved. This is historical
paired evidence plus a source audit, not a run on the new branch.

## Recovery limits

The [read-only readiness diagnostic](namespace-dlq-readiness.md) distinguishes
a single exclusion snapshot from an observed refill after an empty sample.

Pause destructive administration and preserve a consistent snapshot.
Use the [read-only PostgreSQL check](../../evals/scripts/namespace-dlq-visibility.sql)
on primary persistence, then reconcile namespace identities, payloads,
source acknowledgments and application records. A row below the bound
alone does not prove it is safe to replay. Restarting, swapping Frontends
or relisting cannot move the bound. Do not copy the fixture's metadata
reset into production or reuse a saved purge bound. Keep Rust's unchanged
merge acknowledgment safeguard. It prevents advancing a fresh cursor,
but cannot repair a previously advanced one. This finding concerns the
legacy namespace DLQ, not History Queue V2.
