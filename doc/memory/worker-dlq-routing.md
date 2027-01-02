# DLQ cluster routing and replay after a lost reply

Based on `cd488186fc9f8507a804e8962f561ac30b10ad71` and the
[scoped activity comparison](worker-dlq-activities.md). The pinned server
is `6f1263af4e13f70502187053004d4680d582e043`. Its
[worker wiring](../../go/service/worker/fx.go) supplies local History and
an Admin client factory. Its [merge activity](../../go/service/worker/dlq/workflow.go)
dials the source named in the queue key on each re-enqueue attempt.

## Wiring an isolated owner

[register_routed](../../rust/crates/temporal-worker/src/dlq.rs) takes the
owner's default registry, one queue key, the local cluster name, its History
service and a table of cluster names to Admin dialers. The target must equal
the local cluster and the source must have an explicit entry, even when
source and target coincide. Missing bindings and reserved name conflicts
fail before registry mutation. Both activity copies retain only the chosen
dialer. Runtime dial failures use the existing retryable activity error.
An absent route at registration is a configuration error. The owner sets
the default caller priority and owns both workers. The API starts no worker.

## What survives restart in the comparison

The [Go fixture](../../evals/worker-dlq/activities_test.go.inc) uses the
SDK test environment with a new pinned worker component for each activity
invocation. The [Rust fixture](../../rust/crates/temporal-worker/src/dlq/tests/comparison.rs)
rebuilds both registries per attempt and replays each workflow task from
its full synthetic event history in a fresh Run. It repeats with the
default compatibility handlers. The simulated services retain their
records throughout. Go uses SDK retries. Rust dispatches the scheduled
input again according to retryability and the attempt limit. This tests
loss of worker memory without a process kill, real timeouts or durable SQL.

For category 3, History is local to `to`. Admin must be `from`. A target
Admin dial in Rust panics. The first page writes two shard batches. Both
commit, and the second returns Unavailable instead of an acknowledgement.
The retry sends the whole page, so IDs 0, 1 and 2 are each written twice.
The services check the write and acknowledgement counts before accepting
a delete. The first delete through ID 2 loses its reply after removing
three messages. Repeating the same delete returns zero. Only then does the
next read use cursor `00ff80`. ID 3 is written once and ID 4 is excluded.
Merge progress counts four input messages, independent of the delete count.
The trace sorts shard groups because Go iterates a map. Order within a
shard and the original blob bytes are compared. The separate permanent
second-shard failure control leaves progress and deletion count at zero.

Production owners still need to authenticate cluster bindings, authorize
the key and purge range, coordinate exclusive polling and lifecycle, and
account for duplicate writes in downstream processing. No deduplication,
transaction across clusters, shared selector or live queue is provided.

## Actions evidence

[Comparison job](https://github.com/auenkr/temporal-rs/actions/runs/53278483170/job/164995490384)
at `e8f3b3423ba722f4f7e5f8a7d1754bf13bce307a` passed the pinned Go SDK
case, all 11 Rust DLQ tests, a diff of the 42-line traces and library Clippy
with warnings denied. [Artifact 18457888298](https://github.com/auenkr/temporal-rs/actions/runs/53278483170/artifacts/18457888298)
contains the traces, revisions, test logs and the formatting patch applied
on the runner before compilation. The following commit incorporates that
patch and this note.
