# MySQL Continue-As-New rollback

Go 6f1263af4e13, common/persistence/sql/execution.go UpdateWorkflowExecution,
appends predecessor then successor before txExecuteShardLocked. A stale
predecessor version rolls back the current pointer and mutable state while
both histories survive. Keep the ordinary Rust store API compatible.

Rust History also has a guarded publication API. For MySQL updates with a
successor and history, keep both appends, tree metadata, pointer and both
execution writes inside the shard transaction through the final owner check.
A rejected version leaves no nodes to expose to a successor owner.

Dispatch Persistence with only reset_fences=mysql_continue. The eval checks pinned
Go source ordering and exercises ordinary failure, guarded failure and retry
on the pinned MySQL schema. This is a source oracle, not a live Go invocation.
