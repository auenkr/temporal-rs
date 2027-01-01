# Reserving a resize revision before activity dispatch

The [receipt-only control](worker-controller-resize-unseen.md) let a previously
uncommitted retry overwrite an independent writer. The additional
`EvalRevisionDriver` experiment gives the simulated provider an ordering
primitive absent from the pinned ECS adapter.

## Protocol and replay

The [harness](../../evals/worker/testdata/deployment_resize_test.go) asks the
single loopback provider to reserve the next revision for the sole target
`demo/fixture` and a specific desired size. The returned number goes into a
Temporal signal for a specific run. The driver waits for that signal before
scheduling each activity and copies the revision into the fixture compute
config. The pinned Go activity forwards that config to the custom provider.
The [Rust eval handler](../../rust/evals/controller_live_launch.rs) accepts
it on the scoped revision workflow. A retry reuses the scheduled payload.
Replaying a history never calls the allocator.

The provider handles one request at a time. It reads the current reservation,
checks revision and desired size, and replaces the target file by rename.
That file contains the issued revision, desired size, actual capacity and
identity of the activity that applied the current revision. Reserving a new
intent immediately invalidates older ones while leaving capacity unchanged.
The simulated first delivery is dropped before mutation, leaving no applied
receipt for the old activity. The replacement receives an explicit stale
error on its second and final attempt. The workflow checks the error type
and message before waiting for a fresh revision.

## Assumptions and production limits

- One trusted allocator orders all intents for this target. All writers must
  participate, including registration and older Workers. The harness delivers
  each reservation once and in order. Production needs idempotent allocation,
  durable delivery and recovery for a reservation whose signal never arrives.
- The single server and rename model atomic comparison and mutation during
  Worker replacement. This does not test concurrent provider replicas, disk
  loss or power failure. Replicas need a shared transactional write boundary.
- The pinned ECS adapter passes cluster, service and desired count to
  UpdateService. It cannot attach this conditional revision. A separate
  revision check followed by an unconditional external write allows an older
  in-flight call to land last. This experiment adds no production guarantee.
- The driver and replay are Go. Both Go and Rust execute resize activities.
  Shared polling, production workflows and defaults remain unchanged.

## Focused evidence

[Actions 53049224159](https://github.com/auenkr/temporal-rs/actions/runs/53049224159)
passed on `9efabdab54cbff22c1e24ea1bc5674f58a05f53a` from `057b1175e`.
Use `deployment-provider.yml` with `controller_lifecycle=validation` and
`public_delete=false`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53049224159/artifacts/18363644173)
includes `rust-go/resize-revision.tsv`, `resize-revision.pb`, both
`resize-revision-writer-*.pb` histories, the controls and `provider.log`.
The Go SDK replayed all 11 resize histories.

Driver run `01a2ce48-3e17-75d8-ab7a-a5dcf03f7b2d` used two independent
writer runs. The trace brackets contain namespace, workflow ID, run ID,
activity ID, size, attempt and supplied revision. The leading number is the
provider's current revision.

| Replacement | Independent writer | Unseen retry | Fresh activity |
| --- | --- | --- | --- |
| Rust to pinned Go | Revision 2 set four | Revision 1 rejected, four retained | Revision 3 set seven |
| Go to fresh Rust | Revision 5 set four | Revision 4 rejected, four retained | Revision 6 set two |

The receipt-only control still overwrote four on both unseen retries. The
original committed-reply-loss control still suppressed both duplicate writes.
The branch includes the runner's formatting patch.
