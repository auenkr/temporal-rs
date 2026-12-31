# Resize receipts across Worker replacement

The pinned Go server at `6f1263af4e13f70502187053004d4680d582e043` uses
`auto-scaled-workers` at `782664acf475`. In `wci/workflow/compute_provider/registry.go`,
`RequestContext` identifies namespace, deployment and build. Two requests can share
all three fields, compute config and desired size. In `workflow/activities.go`,
`Activities.UpdateWorkerSetSize` derives a timeout context from the activity
context and forwards it to the provider. This gives a custom provider a way to
read SDK activity metadata without changing the workflow payload.

The [Go fixture](../../evals/worker/testdata/deployment_resize_test.go) opts in
only for `EvalReceiptDriver` with `receipts=enabled` on `eval-set`. The pinned
activity calls the fake Go provider, which reads `activity.GetInfo(ctx)`.
The [scoped Rust handler](../../rust/evals/controller_live_launch.rs) reads
`ctx.info` on the private queue. The provider receives namespace, workflow ID,
run ID and activity ID as the receipt key. It binds the desired size to that
key and rejects conflicting reuse. Attempt is diagnostic only. The single
loopback provider serializes requests and replaces capacity and receipts in
one JSON file by rename. The Workers share no local storage.

## Production boundary

This recognizes a committed operation on redelivery when the activity ID is
unique within the run. A retry without a receipt could be the first delivery
that reaches the provider. Its attempt number cannot establish whether another
write superseded it. A new schedule, reused activity ID or continue-as-new
requires a separate identity policy. The receipt supplies no ordering across
registration, resize, other writers or runs. See the [real registration
overlap](worker-controller-resize-order.md) for the separate controller race.

The pinned `compute_provider/aws_ecs.go` sends cluster, service and desired
count to UpdateService. It carries neither this receipt nor a conditional
generation. A side file and an external service call leave a crash window in
either write order. Production would require atomic provider support or an
authoritative coordinator with ordering and reconciliation across every writer,
including older Workers. File rename here models a single provider commit
across Worker replacement. It does not test provider power loss or AWS.
No shared polling, production defaults or controller history semantics change.

## Focused evidence

[Actions 53044557723](https://github.com/auenkr/temporal-rs/actions/runs/53044557723)
passed on `98260c5d2370b0e4ed830ca7ef85d23b74dece1a` from `80d843b9e`.
Use `deployment-provider.yml` with `controller_lifecycle=validation` and
`public_delete=false`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53044557723/artifacts/18362751953)
contains `rust-go/resize-guard.tsv`, `resize.tsv`, `provider.log` and the
three resize histories. The branch includes the runner's formatting patch.

Run `01a2ce23-1736-7610-92d9-ae5d1490a01f` lost both original replies.
A fixture writer set four while the activity Workers were stopped each time.

| Replacement | Retry on attempt two | New activity on attempt one |
| --- | --- | --- |
| Rust to pinned Go | `7` retained 4 | `later-7` changed 4 to 7 |
| Pinned Go to fresh Rust | `2` retained 4 | `later-2` changed 4 to 2 |

The unguarded stale control overwrote four both times. The control without
intervening writes changed capacity twice across four deliveries. All three
Go driver histories replayed without workflow task failures. The Rust Worker
executed activities for this probe. The resize driver itself runs only in Go.
