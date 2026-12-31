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
