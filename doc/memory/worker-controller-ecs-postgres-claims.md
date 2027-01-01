# Shared PostgreSQL claims for the loopback Worker adapter

`ecs-loopback-eval` is still disabled by default. Explicit
`register_postgres` in the [Rust adapter](../../rust/crates/temporal-worker/src/deployment/ecs_loopback.rs)
selects PostgreSQL instead of the [file backend](worker-controller-rust-ecs-loopback.md).
Both the HTTP endpoint and database address must be loopback. The Actions
fixture provisions a private PostgreSQL instance in a network namespace
with only loopback. Its trust authentication and unencrypted connection
are limited to the disposable test. This is not a production connection
configuration.

## Claim lifecycle

`eval_ecs_claims` has a primary key on target, a random owner ID and the
serialized activity identity and desired count. The fixture has one account,
region and cluster, with two service names. The target excludes the caller,
process, attempt and activity ID. In a broader deployment it would need a
canonical resource identity covering account, partition, region, cluster and
service aliases. All writers must use the same authoritative store.

The Worker must observe one successful autocommitted insert before it can
send HTTP. A conflict blocks the call. Storage errors and timeouts fail
closed with no file fallback. A lost insert acknowledgement may strand a
claim even if nothing was sent. The adapter never issues a status read to
release a claim. On a matching direct acknowledgement it deletes only the
row with its own owner ID. A lost delete acknowledgement is ambiguous about
whether the row remains. This gate serializes unresolved sends and does not
keep a permanent history of already acknowledged operations.

## Recovery limits

No lease, timeout or matching capacity can prove an older request will never
apply. The simulator draining a request does not unblock it. Recovery needs
operation-specific terminal evidence or provider-enforced ordering before a
claim can be safely cleared. A database outage also blocks healthy unrelated
targets until the store returns. The test restarts the same database with
its data intact. It does not test replica promotion, split brain or lost
storage. The separate [failover experiment](worker-controller-resize-failover.md)
used a different simulated provider that owned capacity in PostgreSQL.

## Focused evidence

[Actions 53058831768](https://github.com/auenkr/temporal-rs/actions/runs/53058831768)
passed at `4d8b562fb2629fd4674199d06b6791eee23a67cf` from `fc00965b1`.
Use `controller_lifecycle=ecs-loopback` in `deployment-provider.yml`.
The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53058831768/artifacts/18368059831)
contains `ecs.log`, `modules.txt` and runner formatting. Pinned Go and the
Rust file controls passed alongside the PostgreSQL case.

Eight Rust processes reported ready before the harness released their
individual pipes. Each had a separate working directory and no claim path.
`race-5` won and sent seven once. Seven peers were blocked. A fresh process
retried attempt two and was blocked. The independent service accepted four.
With PostgreSQL stopped, both targets returned storage unavailable and sent
nothing. After restart the row including owner and operation was unchanged.
The simulator drained its delayed write. Attempt three and a different
activity remained blocked. The independent service accepted two. The final
wire sequences were `[7]` and `[4, 2]` with zero capacity reads.

[Initial run 53058267098](https://github.com/auenkr/temporal-rs/actions/runs/53058267098)
failed in the harness when buffered stdin consumed another process's start
byte. The corrected test uses a readiness message and private pipe per child.
All deliveries use synthetic registry tasks on the same runner, without
shared polling or live AWS access.
