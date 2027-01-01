# Supervised private Workers and orphan recovery

The earlier [supervisor experiment](worker-controller-ecs-supervisors.md)
kept Worker creation in the driver. A supervisor could therefore validate
ownership without knowing whether its child still ran. The opt-in
[Rust supervisor](../../rust/evals/ecs_supervisor.rs) now launches and joins
real Worker processes in the child lifecycle cases. The stock Go child has
no database address. Both implementations use the isolated Temporal namespace,
private activity queue and loopback HTTP simulator.

## Ordering

1. Acquire durable ownership. Before spawning, conditionally mark `child_pending`
   under the exact owner, epoch and database session with no unresolved claims.
   A failed or uncertain spawn can leave admission stranded by design.
2. Reject duplicate launch and release while the child is outstanding. For a
   normal stop, kill and wait for the owned process after workflows complete,
   then clear its pending marker. Release still checks for unresolved claims.
3. After supervisor death, leave the marker and owner intact. The [Linux test
   driver](../../evals/worker/testdata/controller_ecs_child_test.go) acts as a
   child subreaper. It opens a pidfd before killing the supervisor, checks
   adoption with a nonblocking wait and signals the exact child via the pidfd.
   Only a matching `wait4` result with the expected termination signal permits
   the driver to record shutdown for the observed owner and epoch.
4. Recording shutdown alone leaves ownership in place. A separate explicit
   recovery update requires the same owner and epoch, confirmed shutdown and
   an empty claims table. No recovery command deletes an ECS claim.

## Limits

The isolated driver is trusted to attest shutdown and control all scheduling.
PostgreSQL cannot verify that OS evidence across machines. Supervisor death,
connection loss and a PID alone are insufficient. Stock Go can continue to
write while orphaned and does not create durable claims. The clean recovery
case requires confirmed workflow completions and no outstanding sends. A
lost stock response would need independent terminal evidence. Do not infer
safe automatic failover or enable shared polling. These tests run on one
Linux host with private simulated endpoints and fixture credentials.

## Focused evidence

[Actions 53066412370](https://github.com/auenkr/temporal-rs/actions/runs/53066412370)
passed at `b796f01972866799e40b8632e1c42dd83b23b328` from `0af250bf1`.
Inputs were `controller_lifecycle=ecs-loopback` and `public_delete=false`.
The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53066412370/artifacts/18371772954)
contains `ecs.log`, pinned modules and pre-build formatting. All five planned
cutover cases and nine scheduled replacement controls passed.

The clean sequence handed Rust to Go and back, then launched stock Go again.
After the supervisor exited, adopted Go child 26286 completed `orphan` on
attempt one. The peer remained denied before shutdown, after waiting and
after recording shutdown. Explicit recovery of epoch 4 allowed Rust to resume.
Primary writes were `[7, 4, 3]` and independent writes `[5, 4, 2, 1]` with zero
reads. In the lost-reply case, waiting for Rust child 26392 at epoch 1 still
left recovery and peer acquisition denied. The original claim was unchanged,
with `[7]` on the wire, no independent sends and zero reads.
