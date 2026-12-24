# History shard ownership

The controller in `rust/crates/temporal-history/src/shard` takes a membership resolver and a
factory. A concrete history engine must implement `EngineFactory` and `Engine` before the service
can run. The tests use an in-memory store that can lose responses, delay writes and transfer the
lease to another host. They do not establish that a Rust history server can replace Go yet.

As in Go, starting a controller twice registers just one listener. Stopping before startup is a
no-op, and a controller that was started and then stopped cannot be restarted. The controller
holds the task-list lock across listener registration to avoid racing shutdown.

## Connecting the service

`temporal_server::services::history::shard_controller` takes the history service's `Shared`
and an `EngineFactory`. It uses the cluster's configured shard count after database overrides,
the history membership resolver, and the same persistence managers as the other services. It
also configures the shared event cache and registers archival tasks when history or visibility
archival is enabled.

Call `start` before joining the ring. Waiting for `initial_shards_acquired` inside
`Service::start` would block startup because membership joins after the service starts.
The startup integration test uses SQLite and the actual membership monitor with a test engine.
The binary still rejects history until a real engine and gRPC handlers are registered.

## What the range ID guarantees

A shard can reserve task IDs only after it updates the range ID in storage. The range ID fences
old writers even while the previous owner still thinks it owns the shard. A write whose result
is unknown keeps its lower bound on reads until the range changes. A second request may fail
while the shard is acquiring, or wait behind the renewal and then use the new range.

Timer reads have a second boundary. The next owner resumes at the highest **persisted** scheduled
queue cursor. An unpersisted watermark seen by the previous host is local to it. In particular,
that host can still compute a new watermark after losing its lease. The race test checks for
late tasks from ranges up to the reader's range. A separate handoff test saves a timer cursor
and moves the shard to a host with an earlier clock, then checks where its first timer lands.

## Comparing Go and Rust

Go's `taskKeyManager.getExclusiveReaderHighWatermark` advances the shared minimum scheduled
time for every queue, including immediate queues. Polling the transfer queue can therefore
change when a timer fires. The shift is applied before truncating to milliseconds.

`shard-compat.yml` overlays `evals/shard/testdata/task_keys_test.go` into Go's shard package.
It feeds the Rust test `compare_go_task_keys` 10,000 operations with a changing clock. The test
checks IDs, visibility timestamps and reader watermarks before and after completion. It is
ignored in a plain Rust run because the Go vectors are generated on the Actions runner.
The comparison uses one category per write since Go map iteration can reorder categories.

## Shared service clients

The server constructs the history client when it builds Shared, before any service joins
membership. Even a test starting only frontend and matching therefore needs a configured
history resolver. The matching client is lazy. Keep its resolver when testing history so
the engine can obtain the same cached client through Shared::matching. Joining a ring
or making a network call is not required to construct either client.

The startup fixture releases TCP listeners before the server binds their ports. Allocate
all ports in one batch and serialize the fixtures so they cannot reuse each other's ports.
This still leaves a window for other processes. Wait for the server task alongside startup
so an early exit reports the actual error. A previous CI failure only said the server
stopped, which is insufficient to establish whether port reuse caused that failure.
