# Cooperating supervisors for planned ECS cutover

The [private driver](../../evals/worker/testdata/controller_ecs_private_test.go)
finishes confirmed work and joins its Rust poller before starting admission.
It owns all producers and Worker launches. The [supervisor harness](../../evals/worker/testdata/controller_ecs_supervisor_test.go)
starts separate [Rust processes](../../rust/evals/ecs_supervisor.rs) with
distinct working directories, local lock files and PostgreSQL connections.
They share a primary through the loopback bridge. This models separate local
state on one Actions host. The original [local check](worker-controller-ecs-cutover.md)
remains a separate control.

A singleton row holds a random owner, monotonically increasing epoch and
backend PID. Acquisition conditionally updates an empty owner and requires
an empty claims table. Checks and release require the same session, owner,
epoch and no outstanding claims. The driver checks before launch and after
workflow completion and joins the stock child before requesting release.
A dead connection ends the supervisor. Neither session loss nor timeout
clears the durable owner. No automatic takeover occurs.

The two fault injections happen before any stock launch. In this isolated
fixture the driver can prove no child was launched, join the dead supervisor,
compare its durable row and explicitly reset that epoch with no claims. This
is a simulation of operator intervention. Never use session loss as evidence
that an external Worker stopped. No reset touches `eval_ecs_claims`.

## Scope

The protocol serializes cooperating launch decisions. Stock Go never checks
an epoch, PostgreSQL ownership or a Rust claim. The check and HTTP call are
separate. A running or independently started Worker could still write after
session loss. An empty claims query assumes pre-existing senders and queued
retries were quiesced externally. It cannot exclude an uncoordinated insert,
unknown stock send, split brain or lost database state. Keep shared polling
disabled. See the [stock handover controls](worker-controller-ecs-mixed.md)
for unsafe crash replacement and the [wrapper](worker-controller-ecs-wrapped.md)
for participating per-request claims.

## Focused evidence

[Actions 53065227148](https://github.com/auenkr/temporal-rs/actions/runs/53065227148)
passed at `be002ee0ea95fdb11877c2e44e9ddbe74915f9e5` from `28a387e7c`.
Inputs were `controller_lifecycle=ecs-loopback` and `public_delete=false`.
The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53065227148/artifacts/18371847467)
includes `ecs.log`, pinned modules and the pre-build formatting patch.

PostgreSQL reported both updates waiting on locks before the barrier opened.
Only one acquired epoch 1. Terminating its backend left the peer denied.
After explicit reset, epoch 2 survived primary shutdown and restart. A fresh
supervisor was denied until the second explicit reset. Epochs 3 and 4 then
serialized two private Go Worker launches. The former owner could neither
validate nor release epoch 4. The final row was idle at epoch 4. Recorded
writes were `[7, 4]` and independent `[2]`, with zero capacity reads. Two
separate supervisors also refused admission against a surviving ambiguous
claim, leaving epoch zero and the original claim unchanged. All three planned
cutover cases and nine scheduled replacement controls passed.
