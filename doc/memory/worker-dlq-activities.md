# Standard Worker DLQ activities with injected services

Base `6029d87b708b837b280f5e3d4aa5841d802976e4` from
[queue composition](worker-parent-composition.md). Pinned Go
`6f1263af4e13f70502187053004d4680d582e043` registers the workflow on
`default-worker-tq`. The [manager](../../go/service/worker/worker.go)
registers the same three [DLQ activities](../../go/service/worker/dlq/workflow.go)
on both the default and `temporal-sys-dlq-activity-tq` workers.
The Rust library already contained their implementations. The earlier
[invalid-category comparison](worker-global-live.md) did not exercise a
successful merge or the Admin write path.

## Registration contract

Use [dlq::register_scoped](../../rust/crates/temporal-worker/src/dlq.rs)
with a mutable default Registry, an Arc of Dlq containing the injected
History service and Admin dialer, and one Key. It adds one workflow and
three activity names to the default registry and returns the dedicated
queue name and activity-only Registry. Reject invalid scope or reserved
name collisions before installing anything. Use the returned dedicated
registry with its preemptable caller. The default queue owner sets
background_high on the shared registry. No selector or poller is added.

Both activity copies reject any mismatch of category, source or target
before service calls, including before dialing Admin. The scope check is
specific to these registrations. Existing unrestricted registrations
remain available. Callers must control the injected clients and authorize
the destination. A key comparison cannot authenticate a remote endpoint,
limit the range of an authorized purge, or fence another worker.

## Synthetic comparison

[Runner](../../.github/workflows/worker-dlq-activities.yml) copies the
[Go fixture](../../evals/worker-dlq/activities_test.go.inc) into the pinned
package only on Actions. The SDK test environment runs the real workflow
and activities with PreferProtoDataConverter. The [Rust fixture](../../rust/crates/temporal-worker/src/dlq/tests/comparison.rs)
feeds synthetic workflow events to Run, dispatches each scheduled activity
through the registered handler and returns completion events. It repeats
with the default compatibility copy. The harness models retries from
retryability and maximum attempts. It does not simulate wall-clock backoff.
No live queue, server, SQL database or network client participates.

[First comparison](https://github.com/auenkr/temporal-rs/actions/runs/53267116230)
passed at `e772f2e91e128a69023949591fd386998f30a9e7`. One unavailable read
retries with the same empty token. The first page groups IDs 0 and 2 on
shard 1 and ID 1 on shard 2, preserving blob bytes and order within a
shard. The second shard call fails once. The next attempt dials the source
again and resends both groups. Go map iteration has no stable shard order,
so the trace sorts complete groups and records the partial attempt by
count. A successful shard can receive a duplicate. Neither the fixture nor
the activity guarantees exactly-once writes. Deletion through 2 retries
without re-enqueuing the page. Cursor 00ff80 returns IDs 3 and 4. Inclusive
maximum 3 excludes 4 and ends the merge despite a nonempty continuation.
The query reports last ID 3 and four messages processed.

The read handler used to pass raw payload data regardless of encoding.
Go's converter decodes JSON base64 strings and byte arrays into the same
opaque bytes and JSON null into an empty token. Rust now follows these
cases, preserves binary/plain, accepts binary/null and rejects malformed or
unsupported encodings before History. This is a scoped DLQ decoding change.

[Expanded comparison](https://github.com/auenkr/temporal-rs/actions/runs/53273072125/job/164978041732)
passed at `8a89a842f1781677d93c2332a8c709d75b7929fe` including the Go SDK
test, all 11 Rust DLQ tests, matching 21-line traces and standard Worker
library Clippy. [Artifact 18456786326](https://github.com/auenkr/temporal-rs/actions/runs/53273072125/artifacts/18456786326)
contains both traces and the formatting patch applied before compilation.
A separate second-shard NotFound produced dlq-error-type-invalid-request,
one source dial, zero deletes and zero progress on both implementations.
A successful first shard write remains possible even on permanent failure.

Remaining dependencies are shared default Worker composition and lifecycle,
trusted History routing, authorization of source Admin clients, ownership
fencing, and live retry and duplicate handling by the backing services.
The fixture exercises merge completion and its delete activity. It does
not drive a standalone purge workflow or enable production polling.
