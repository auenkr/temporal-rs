# Interrupted private ECS supervisor shutdown

The [Rust supervisor](../../rust/crates/temporal-worker/src/deployment/ecs_loopback/supervisor.rs) now records the
owner and epoch in `eval_releases` in the same PostgreSQL statement that
relinquishes admission. The epoch is unique. An explicit recovery command
can return `already-released` from the exact historical receipt. That result
never authorizes a launch. Admission still requires a fresh acquisition.
Normal stale release remains denied.

The [shutdown fixture](../../evals/worker/testdata/controller_ecs_shutdown_test.go)
keeps a Linux pidfd open from launch through child exit. It joins the original
supervisor before invoking recovery. Where the supervisor exited immediately
after waiting, the driver checks the pidfd and attests shutdown against the
exact pending owner, epoch and child PID. Recovery requires no pending child,
no registered PID, no unresolved ECS claim and the old session gone. A backend
PID alone cannot establish child shutdown. No background process recovers a
reservation or removes an ambiguous claim.

## Fault boundaries

* Exit after the child was reaped leaves the durable pending marker intact.
  The peer must remain denied even after shutdown is recorded until explicit
  release succeeds.
* Stopping PostgreSQL after child cleanup prevents the release command from
  committing. After restart the owner remains and there is no receipt.
* For reply loss only the supervisor uses the faulting bridge. Stock Go does
  not insert claims. The bridge withholds the release insert completion until
  idle `ReadyForQuery`, then disconnects. The committed receipt lets a fresh
  process distinguish this outcome from an outage.
* An unresolved Rust write still blocks recovery after child termination.

The driver controls all launches and producers on a single host. This assumes
one authoritative database and trusted evidence of shutdown. It does not
fence independent stock Go writers, establish distributed absence or address
receipt retention at production scale. See the [child](worker-controller-ecs-children.md)
and [startup](worker-controller-ecs-startup.md) cases. Shared polling and
automatic failover remain disabled.

## Focused evidence

[Actions 53068859083](https://github.com/auenkr/temporal-rs/actions/runs/53068859083)
passed at `564c36ec46d27599ef6d35715623067a79503b01` from `878bd5ea9`.
Inputs were `controller_lifecycle=ecs-loopback` and `public_delete=false`.
The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53068859083/artifacts/18373485854)
contains `ecs.log`, pinned modules and pre-build formatting. All seven planned
cutover cases and nine scheduled replacement controls passed.

Epochs 1 and 3 required explicit recovery after the wait interruption and
outage. Epoch 5 already had its receipt when the bridge dropped confirmation.
For each epoch, two recovery replays returned `already-released` while a
replacement Rust child was active. The complete replacement admission row
stayed identical and the six completed epochs had six receipts. Epoch 7
retained its ambiguous claim through repeated recovery attempts and rejected
peer acquisition. The shutdown case took 7.66 seconds. Wire sequences were
`[7]` and independent `[6, 5, 4, 3]` with zero capacity reads.
