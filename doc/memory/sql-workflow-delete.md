# SQL workflow run deletion and current pointer cleanup

[Actions 53044859380](https://github.com/auenkr/temporal-rs/actions/runs/53044859380)
passed at e1204f223 on MySQL 8.4 and PostgreSQL 17.5. Dispatch Persistence
with `reset_fences=sql_rollback`. The deletion comparison uses shard 200 for
pinned Go 6f1263af4e13 and 201 for Rust, both seeded by Go with two runs.

Go common/persistence/sql/execution.go returns DeleteFromCurrentExecutions
errors directly. Both plugins call assertArchetypeIDSpecified before issuing
SQL. Zero yields serviceerror.Internal with `ArchetypeID not specified`.
Rust previously converted that validation failure to Other. CurrentKey::delete
now preserves Internal for table selection and retains the existing database
error conversion for execution. This is a direct store contract. Both managers
already default an omitted archetype to workflow before calling the store.

Each engine matched eight intermediate states. Invalid archetype and stale
predecessor pointer deletion leave the successor current. Removing the old
run twice leaves the successor and its requested signal. Removing the matching
pointer twice leaves the successor execution, then deleting that run twice
clears both execution and signal sets. History nodes, branch metadata and
replication tasks remain byte-identical throughout. These store operations
are separate from service-level retention and history cleanup.

## Interrupted predecessor cleanup

[Actions 53045645064](https://github.com/auenkr/temporal-rs/actions/runs/53045645064)
passed at 4853c5484 on PostgreSQL 17.5 and MySQL 8.4. The same sql_rollback
selection includes Go interrupting and retrying on shard 210, Go interrupting
and Rust retrying on 211, and Rust interrupting and Go retrying on 212.

The Go transaction wrapper and Rust test-only task scope inject an error
after the final executions DELETE succeeds, before commit. This tests a
known rollback through the normal error path. It does not simulate a crash
or a lost reply. Both stores returned Unavailable identifying the failed
DeleteFromExecutions operation. A separate connection read the original
rows in executions, activity, child, request cancel, signal and timer maps,
requested signal sets, CHASM nodes and buffered events. Compare each shard
with its own pre-delete rows so generated buffered IDs are checked too.

The retry removed only the predecessor in all nine tables. A further Go
delete succeeded without changing any row. The successor's current pointer,
history nodes, branch metadata and replication tasks remained unchanged at
every observation. No production cleanup change was needed.
