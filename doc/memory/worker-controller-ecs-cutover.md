# Planned Rust to stock Go cutover on the private ECS queue

The [driver](../../evals/worker/testdata/controller_ecs_private_test.go) owns
the only producer and all poller processes in a fresh Temporal test namespace.
It waits for its workflows to finish, pauses scheduling and joins the old
poller before admitting stock Go. These are explicit harness preconditions.
The readiness probe cannot discover arbitrary queued work or other producers.

The [Rust probe](../../rust/evals/ecs_private.rs) is compiled only into the
focused loopback test. In cutover mode the Rust poller holds a shared lock
for its lifetime. The probe requires an exclusive lock on the same file and
queries the loopback primary with a three-second bound. It requires a node
outside recovery and an empty `eval_ecs_claims` table across all targets.
The query is read-only. Busy locks, outstanding rows, connection failures,
timeouts and missing probe results cannot authorize stock Go. On success the
[supervisor](../../evals/worker/testdata/controller_ecs_cutover_test.go) keeps
the probe alive and holding the lock until the stock process is joined.

## Limits

The lock coordinates cooperating processes on one host with a common inode.
It is not a distributed fence. The supervisor controls startup in this test.
Stock Go checks neither the file nor the database. Losing the supervisor or
probe during the stock window, independent restarts and multiple hosts would
require external fencing. A reachable primary must be authoritative and
retain its data. An empty table says nothing about historic untracked sends,
stock Go work or a pending Temporal retry after successful claim release.
The clean scenario starts from confirmed workflow completion with no such
retry. Do not infer readiness from elapsed time, apparent capacity or a
simulator drain. There is no automatic clearing of ambiguous rows.

For crash replacement see the [stock controls](worker-controller-ecs-mixed.md)
and [participating Go wrapper](worker-controller-ecs-wrapped.md). A clean
planned transition gives no protection against new ambiguous writes once
stock Go takes over. Keep shared polling disabled.

## Focused evidence

[Actions 53064079927](https://github.com/auenkr/temporal-rs/actions/runs/53064079927)
passed on `29073e7c39b10d37aebd51eded42c3c825928030` from `9c329f9ef`.
Inputs were `controller_lifecycle=ecs-loopback` and `public_delete=false`.
The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53064079927/artifacts/18370892110)
contains `ecs.log`, module versions and formatting applied before compilation.
All nine scheduled handover controls also passed.

* Clean (7.43 seconds). After confirmed Rust size seven the empty table still
  yielded `busy` with the poller active. After joining it, stopping PostgreSQL
  yielded `unavailable`. Restart restored `ready`. A competing probe saw
  `busy`. Stock Go completed size four and independent size two on attempt
  one. Wire sequences were `[7, 4]` and `[2]` with zero reads.
* Unresolved (15.98 seconds). After lost reply, timeout retry, conflicts and
  simulator drain, the stopped Rust pool yielded `blocked`, then `unavailable`
  with PostgreSQL down and `blocked` again after restart. Fresh probes saw
  the same durable obstruction. The driver verified the exact original row,
  `[7]` and independent `[4, 2]` with zero reads. Stock Go never started.
