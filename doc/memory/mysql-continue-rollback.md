# MySQL Continue-As-New rollback

Go 6f1263af4e13, common/persistence/sql/execution.go UpdateWorkflowExecution,
appends predecessor then successor before txExecuteShardLocked. A stale
predecessor version rolls back the current pointer and mutable state while
both histories survive. Keep the ordinary Rust store API compatible.

Rust History also has a guarded publication API. For MySQL updates with a
successor and history, keep both appends, tree metadata, pointer and both
execution writes inside the shard transaction through the final owner check.
A rejected version leaves no nodes to expose to a successor owner.

Dispatch Persistence with only reset_fences=mysql_continue. The isolated
MySQL 8.4 job runs Rust first, then runs a Go test from the pinned module
against the same disposable schema. No external service or schema change
is required. The SQL comparison includes all columns except shard_id,
including both run IDs, serialized states, history blobs, transaction IDs
and branch metadata. Payloads are opaque store fixtures.

| Go shard | Scenario | Ordinary Rust | Guarded Rust |
| --- | --- | --- | --- |
| 21 | predecessor version 3 against stored 1 | 11 | 17 |
| 21 | retry with version 2 | — | 12 |
| 23 | range 10 after takeover to 11 | 13 | 14 |
| 23 | retry by owner 11 | 16 | 15 |

The takeover is a deterministic range change before the write. It tests
stale-owner rejection and recovery, not concurrent COMMIT scheduling.
After either rejection Go and ordinary Rust keep two nodes and one tree.
Guarded Rust keeps none. All retain only the unchanged predecessor and
its current pointer. Successful retries converge on two executions, two
nodes, one tree and the successor pointer. Go's MySQL session enables
clientFoundRows for replaying identical history upserts.

## Concurrent takeover

The same isolated selector also exercises two overlapping schedules on
the disposable MySQL 8.4 service. Go wraps the shard transaction's Commit
and Rust uses a test-only task-local gate. Both stop after all execution
writes. File signals coordinate clients, and Performance Schema must
confirm lock contention before the test releases either barrier.

| Wait observed | Go | Ordinary Rust | Guarded Rust |
| --- | --- | --- | --- |
| takeover waiting on the writer's shard record before commit | 41 | 31 | 32 |
| issued COMMIT pending and takeover waiting for global write access | 43 | 33 | 34 |

The second schedule uses FLUSH TABLES WITH READ LOCK on a dedicated
connection in the disposable Actions service only. It demonstrates a
server-blocked COMMIT. The first schedule separately proves shard locking
without a global barrier. A third connection checks visibility while blocked.
The takeover transaction checks the successor pointer, both runs, both
history nodes and the tree before committing range 11. A stale range-10
successor update must fail, then range 11 must advance the successor.
All four tables must match Go after recovery, with no InnoDB deadlock
counter increase. These are controlled orderings, not a load test.

[Actions 53035391693](https://github.com/auenkr/temporal-rs/actions/runs/53035391693)
passed all six overlap cases at 19f3d858c. The enabled lock_deadlocks
counter in information_schema.INNODB_METRICS did not increase. Use that
counter on MySQL 8.4 because SHOW GLOBAL STATUS LIKE 'Innodb_deadlocks'
returned no row in the disposable service.
