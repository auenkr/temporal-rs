# Mixed ECS Worker handovers can duplicate writes

[Focused Actions 53061870748](https://github.com/auenkr/temporal-rs/actions/runs/53061870748)
passed at `150d48e7040abc10f1ca236cd0635e1da5d22423` from `320a160fa`.
Use `deployment-provider.yml` with `controller_lifecycle=ecs-loopback` and
`public_delete=false`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53061870748/artifacts/18370665426)
contains the process logs, wire sequences, module versions and runner formatting.
Passing includes reproducing unsafe outcomes. Keep shared polling disabled.

## What ran

The [private Temporal driver](../../evals/worker/testdata/controller_ecs_private_test.go)
uses the [same runtime dependencies](worker-controller-ecs-private.md) and a
fresh server, namespace, database and loopback simulator for each case. The
[Go SDK Worker](../../evals/worker/testdata/controller_ecs_go_test.go) decodes
the pinned activity request and invokes the unmodified `782664acf475` ECS
provider. The activity registration and crash injection belong to the eval.
This exercises real activity scheduling without starting the full controller.
Only Rust uses PostgreSQL claims. The stock Go provider has no claim integration.
The original direct provider and Rust controls still run.

The simulator queues the first seven and drops its HTTP reply. Rust exits on
transport error. Go exits after its provider returns, before reporting to
Temporal. With default settings Go's SDK resends and returns success. With
`AWS_MAX_ATTEMPTS=1` the provider returns an error. In all six histories the
replacement started attempt two after a server start-to-close timeout. The
harness snapshots writes after process exit and again after the retry.

| First → replacement | Attempt one writes | Additional attempt two writes | Later size four |
| --- | --- | --- | --- |
| Rust → Rust | 1 | 0 | blocked |
| Rust → Go | 1 | 1 | accepted |
| Go default → Go | 2 | 1 | accepted |
| Go default → Rust | 2 | 1 | accepted |
| Go single → Go | 1 | 1 | accepted |
| Go single → Rust | 1 | 1 | accepted |

Rust → Go retained the exact original owner and operation while Go sent both
seven and four. Go left no claim for a Rust replacement. In all five cases
that accepted four, draining the delayed original changed four back to seven.
Rust → Rust also blocked a fresh activity after drain. Independent targets
accepted `[4, 2]` in every case, with zero capacity reads.

Do not hand off unresolved targets to stock Go or assume that switching to Rust
recovers unrecorded Go requests. A single SDK attempt still allows another
Temporal delivery. Safe handover needs every writer to enforce the same durable
pre-dispatch gate with internal retries controlled, or provider-side ordering
and deduplication. Previously outstanding requests need terminal evidence
before releasing the target. This loopback test provides no live AWS guarantee.
