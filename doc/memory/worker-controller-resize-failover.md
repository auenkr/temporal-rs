# Synchronous PostgreSQL failover for the resize fixture

This extends the [allocator restart test](worker-controller-resize-postgres.md)
with a separate database cluster for the simulated provider. The Temporal
server continues using the workflow's normal database. The [cluster helper](../../evals/worker/testdata/resize_failover.sh)
uses runner PostgreSQL binaries, private Unix sockets under the test temporary
directory and no TCP listener. Only the focused validation case starts it.

## Protocol

The test starts a primary and a physical standby from a fresh base backup.
It requires `fsync=on`, `synchronous_commit=remote_apply`, a streaming
synchronous peer and a standby in recovery before the workload starts.
Each promotion checks both nodes for equal issued revision, applied revision,
capacity and operation count. It stops the old primary in fast mode, waits for
`pg_ctl status` to return 3 and checks the PID file and socket are absent
before promoting. The promoted node must leave recovery and expose the same
state. A new synchronous peer must be ready before the next application write.
The harness changes the private socket selected by fresh connections only
after these checks.

For each direction the allocator exits after commit without reporting the
revision. After promotion a new allocator resolves the same logical key
before dispatch. The original Worker then applies the resize, but the fake
provider closes the connection after commit without acknowledging the call.
Once the Worker stops, another promotion must preserve that applied capacity.
An independent run sets four before the retry. The replacement must recover
the original revision, reject it as stale and accept a newly reserved resize
from the original driver. The earlier receipt-only and pre-apply loss cases
run separately with their own histories and traces.

## Limits

This tests acknowledged synchronous commits with application-level response
loss and controlled primary shutdown. It does not establish durability after
power loss, simultaneous host loss, asynchronous replication or split brain.
Both nodes share a disposable runner. The harness quiesces writers during
promotion and explicitly selects the new primary. No automatic leader
election, partition fencing or abandoned-intent delivery is tested. The
simulated provider updates capacity and revision in one PostgreSQL transaction.
The pinned ECS adapter cannot make its external write part of that transaction.

## Focused evidence

[Actions 53052941606](https://github.com/auenkr/temporal-rs/actions/runs/53052941606)
passed on `9ae08d6e783f8069af849032ec3b5e20b9dcf7e7` from `e5ebf5c7f`.
Use `deployment-provider.yml` with `controller_lifecycle=validation` and
`public_delete=false`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53052941606/artifacts/18367045838)
contains `rust-go/provider.log`, `resize-failover.tsv`, the driver and two
writer histories and the earlier controls. The Go SDK replayed all 14
resize histories. The private cluster used PostgreSQL 16.16 on Ubuntu.

Driver `01a2ce64-6a5e-72ee-b240-bce1d980577b` saw four promotions. Each
old primary returned stopped status 3 before promotion. The states below
matched on the primary, standby and promoted node.

| Promotion | Lost response | Issued | Applied | Capacity | Operations |
| --- | --- | --- | --- | --- | --- |
| 0 → 1 | Allocation before Rust dispatch | 1 | 0 | 2 | 1 |
| 1 → 2 | Rust apply | 1 | 1 | 7 | 1 |
| 2 → 3 | Allocation before Go dispatch | 4 | 3 | 7 | 4 |
| 3 → 4 | Go apply | 4 | 4 | 2 | 4 |

Go retried revision 1 after independent revision 2 set four. Rust retried
revision 4 after independent revision 5 set four. Both rejected stale writes
and retained four. Fresh revisions 3 and 6 set seven and two respectively.
The receipt-only control still reproduced both unseen stale overwrites.
