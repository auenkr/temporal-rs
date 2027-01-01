# PostgreSQL promotion with an unresolved ECS dispatch

The [loopback eval](../../evals/worker/testdata/controller_ecs_loopback_test.go)
uses the disabled-by-default Rust `ecs-loopback-eval` adapter. Every delivery
starts a separate Rust process in a fresh directory with a synthetic registry
task. The Go simulator and database bridge run in a loopback-only network
namespace. No AWS endpoint, real credentials or shared polling are involved.

## Where the response disappears

* For claim loss the bridge forwards the insert to PostgreSQL, withholds its
  `INSERT 0 1` completion, waits for idle `ReadyForQuery` and disconnects.
  Reading both nodes independently distinguishes a lost reply from a rollback.
* For HTTP loss the Worker sees the successful insert. The simulator queues
  the request and closes the connection before sending the response. The
  harness drains that request between the retry and a different activity.

The [cluster harness](../../evals/worker/testdata/resize_failover.sh) checks
streaming synchronous replication, `remote_apply`, `fsync=on` and identical
rows before fast shutdown. It checks for stopped status and absent PID and
socket before promotion. During the gap both targets still use the old
address. After promotion the harness explicitly directs fresh processes to
the promoted node and checks the remaining claim on its new standby too.

This is controlled failover on one runner. It does not establish automatic
election, partition fencing, crash durability or safety with asynchronous
replication. A stranded claim can block an unsent operation indefinitely.
A matching capacity cannot establish which request took effect. See the
[claim lifecycle](worker-controller-ecs-postgres-claims.md) for release rules.

## Focused evidence

[Actions 53059756149](https://github.com/auenkr/temporal-rs/actions/runs/53059756149)
passed on `a4e6f345557161810d1e0b5828308cab11076bf5` from `056902b90`.
Inputs were `controller_lifecycle=ecs-loopback` and `public_delete=false`.
The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53059756149/artifacts/18367864441)
includes `ecs.log`, pinned modules and the Go formatting patch applied on the
runner before compilation. The existing Go, Rust file and PostgreSQL race
and restart controls passed alongside both promotion cases.

The original target received zero HTTP writes after claim reply loss and
exactly one `[7]` after HTTP reply loss. In each case the old primary returned
status 3 before promotion. Attempt two and an unrelated size-five update
reported storage unavailable during the gap. After promotion attempt three
and a fresh activity remained blocked. The unrelated service accepted `[4, 2]`.
There were zero capacity reads. The original target, owner and operation
matched on the promoted node and its replacement synchronous standby.
