# Rust History dispatch during planned parent-close replacement

Base `1108556bcd971142371a1a587b7b4a3ceb946125`. The previous
[Go History experiment](worker-parent-routing.md) now runs against Rust
History too. The [Actions workflow](../../.github/workflows/worker-parent-sequential.yml)
builds `standard-worker` first with default features and separately builds
`scoped-history` with `eval-parent-routing`. Go Frontend and Matching stay
fixed. Go pin `6f1263af4e13f70502187053004d4680d582e043`. The pinned
[runner overlay](../../evals/worker-readiness/parent_fixture.py) isolates Go
polling, checks the controller before dispatch and injects one lost reply.
The normal Rust History route still targets the system namespace. No changes
to production admission, shared queues or DLQ handling.

## Who enforces each condition

| Component | Responsibility |
| --- | --- |
| [Rust History startup and transfer](../../rust/crates/temporal-server/src/services/history/transfer.rs) | The feature build requires loopback membership, local cluster mode, one of three fixture databases and PostgreSQL on 127.0.0.1 port 5432 over TCP without connection overrides. It resolves the parent namespace by ID and rejects global or mismatched child names and IDs. |
| [Rust dispatch](../../rust/crates/temporal-worker/src/parent_close/routing.rs) | Requires an `evals-parent-UUID` namespace, a UUID path on a numeric loopback gate, one slot, a parent and exactly two distinct actionable children with valid run IDs, one terminate and one request-cancel. Only HTTP 204 releases the signal. Proxies and redirects are disabled. Denials have bounded rechecks, then return Unavailable. No local fallback to shared dispatch. |
| [Rust History engine](../../rust/crates/temporal-history/src/engine/child.rs) | Filters ABANDON, validates child ancestry and first execution, commits termination and in the fixture injects one InvalidArgument after that commit for a matching child-only processor request. This models an ambiguous outcome at the activity boundary. |
| [Standard Rust Worker](../../rust/crates/temporal-server/src/services/worker/isolated/parent.rs) | Retains local namespace name and UUID checks, 1/1 placement and [whole-batch validation](../../rust/crates/temporal-worker/src/parent_close.rs). It never calls the evaluation gate. |
| [Controller](../../evals/cmd/evals/parent_routing_test.go) and [process harness](../../evals/cmd/evals/parent_sequential_test.go) | Owns the exact expected parent and child executions, database setup, executable checks, SIGTERM and Wait, PID checks, namespace recheck and workflow/activity canary evidence. Only this controller decides readiness and process order. Neither History implementation independently proves predecessor exit. |

## Evidence on January 2, 2027

[Actions](https://github.com/auenkr/temporal-rs/actions/runs/53280726255)
passed at `e5baa7965e3c91f3e90d17be1ac3c173f33e8b57` including the Rust
negative scope test. The follow-up commit applies the formatting patch used
before compilation and adds this note. Reproduce with workflow dispatch on
`t3/worker-parent-rust-history` using isolated Actions databases only.

| Worker order | Go History | Rust History | Rust History PID | Reaped then successor Worker PID with Rust History |
| --- | --- | --- | --- | --- |
| Go to Go | passed | passed | 32018 | 32126 then 32152 |
| Go to Rust | passed | passed | 32379 | 32492 then 32516 |
| Rust to Go | passed | passed | 32716 | 32819 then 32840 |

The [routing artifact](https://github.com/auenkr/temporal-rs/actions/runs/53280726255/artifacts/18458124777)
contains six matching normalized traces and raw histories. Each held phase
observed a fresh denied request and Frontend NotFound for slot zero while
the predecessor lived, while no owner existed and before successor readiness.
After release each trace shows one signal, 12 processor events, both workflow
tasks and successful activity attempt 2 on the successor. Child histories show
one termination by the processor with reason `by parent close policy`, one
cancellation request by the processor with the child still running and no
termination or cancellation on the running abandoned child. The application
worker was stopped. The [pending retry artifact](https://github.com/auenkr/temporal-rs/actions/runs/53280726255/artifacts/18459776094)
separately repeats the three duplicate-signal cases with Go History only.

## Limits in priority order

1. Production needs durable ownership and fencing at both dispatch and task
   consumption. A controller decision can become stale before the signal RPC.
   PID checks do not cover partitions, independent launchers or PID reuse.
2. Define authenticated routing and outage recovery across both History
   services. The synthetic gate admits a single batch shape, slot and local
   namespace. The comparison does not test sustained outages or controller loss.
3. Verify cross-namespace authorization, active-cluster forwarding, multi-slot
   load, and abrupt failure. A cancellation request does not demonstrate
   application cancellation completion. No unrestricted Worker was exercised.
