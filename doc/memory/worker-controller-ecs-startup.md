# Interrupted startup of supervised private Workers

The previous [child lifecycle eval](worker-controller-ecs-children.md) relied
on a PID returned over stdout. A supervisor can die between spawning a live
Worker and reporting it. The opt-in [Rust supervisor](../../rust/evals/ecs_supervisor.rs)
now reserves `child_pending` before launch, records `child_pid` conditionally
on the same owner, epoch, pending marker and database session after spawn,
then reports the child. A failed exec or uncertain registration leaves the
reservation intact. Normal stop waits for the child before clearing both fields.
A recorded PID is diagnostic. Its presence does not prove readiness and its
absence does not prove the Worker is gone.

The [startup fixture](../../evals/worker/testdata/controller_ecs_startup_test.go)
puts each supervisor in its own Linux process group before execution. Children
inherit that group. The test driver becomes a subreaper before starting the
supervisors and waits for supervisor exit before checking for adopted children.
For a live orphan it checks group membership, uses a pidfd for termination and
waits for the exact child and signal. For every stage it requires `ECHILD`
from a group-specific wait before recording absence. A surviving pending
marker blocks the conditional reset. Recording absence still leaves the
owner in place until a separate owner and epoch matched recovery succeeds
with no unresolved ECS claims.

This is a controlled single-host experiment. It relies on the driver retaining
its subreaper role and the fixture children staying in their original group.
It cannot certify absence after host loss, process group escape or a change
of supervisor host. Without positive evidence keep admission blocked. No
production polling, automatic failover or claim cleanup is enabled.

## Focused evidence

[Actions 53067653541](https://github.com/auenkr/temporal-rs/actions/runs/53067653541)
passed at `dfce5c6aef11582ab284dfecf9844468c789682c` from `8cb3ccf6b`.
Inputs were `controller_lifecycle=ecs-loopback` and `public_delete=false`.
The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53067653541/artifacts/18372846560)
contains `ecs.log`, module versions and pre-build formatting. All six planned
cutover cases and nine scheduled replacement controls passed.

* Epochs 1, 3 and 5 covered exit after acquisition, exit after pending commit
  and a missing executable. All three groups were confirmed empty and required
  explicit recovery before peer acquisition.
* At epoch 7 unregistered Go PID 26331 completed size five. At epoch 9 Go PID
  26353 matched its durable record and completed size four despite supervisor
  exit before notification. Both required confirmed termination. After recovery
  Rust completed size two on attempt one. Independent writes were `[5, 4, 2]`.
* At epoch 11 unregistered Rust PID 26381 sent `[7]` and lost the simulated
  HTTP reply. After termination and group absence the claim still matched the
  original row. Both recovery and peer admission failed. No capacity reads
  occurred in the startup sequence.
