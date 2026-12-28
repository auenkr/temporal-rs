# Dedicated migration activity dispatch

Follow-up to `207e4be3d`. Catchup uses the default task queue. To
exercise both dedicated queues independently, the test runs a Go SDK
driver on `migration-routing-probe` in each isolated namespace. The
driver schedules one remote metadata activity with an explicit task
queue. This is a routing probe, not a change to what a migration
workflow schedules.

The Actions-only Go overlay reads DedicatedActivityWorkerOptions on
both pinned migration components and the actual sharded activity
prefix. It never constructs their activity dependencies. The control
uses activity-only Go SDK workers with a single mock GetMetadata
method, registered with that prefix for the sharded worker. The Rust
service uses the guarded shared registry, with mock providers checking
their queue, workflow, method, namespace input and attempt. No
production worker, replication client or real metadata lookup is
enabled. The existing catchup cases run alongside this probe.

* Classic uses `temporal-sys-migration-activity-tq` and `GetMetadata`.
  Its synthetic response has four shards.
* Sharded uses `temporal-sys-migration-sharded-activity-tq` and
  `ShardedGetMetadata`. Its synthetic response has 32 shards.
* Both return the handling queue as NamespaceID. The retry case
  requires attempt two with RetryOnce as the previous failure. Each
  crossed name must fail on the opposite queue before the provider
  handles it. The default queue intentionally registers both names
  for compatibility and is outside the crossed-name assertion.

Raw histories link the scheduled queue, name, request, retry limit,
activity start and terminal event to the expected worker identity.
The driver checks the result and requires a failed workflow for each
crossed name. Go and Rust have different supported-method inventories
in this probe, so the full supported-name list is not compared.

## Evidence

[Actions 52273308008](https://github.com/auenkr/temporal-rs/actions/runs/52273308008)
passed at `32dfdb1d2610032dd2e13983048f95ef8badc1a4` with Go
`6f1263af4e13f70502187053004d4680d582e043`. Artifact `18040233270`
retains the 12 dedicated histories and four catchup regressions.
Each owner passed both correct routes, both retries and both crossed
names. Wrong-queue attempts returned ActivityNotRegisteredError naming
the requested method. Matching reported each owner on all three
activity queues. Both formatting patches were empty.

Run 52271323009 stopped after the six Go cases. The fixture stopped
the dedicated workers before querying Matching, which had already
removed their pollers. Keep workers alive until test cleanup and stop
them before closing their clients.
