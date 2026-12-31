# SQL ListConcreteExecutions during migration

Pinned Go 6f1263af4e13 common/persistence/sql/execution.go returns nil and
serviceerror.Unimplemented for every ListConcreteExecutions request. The
execution manager propagates that error before deserializing any states.
Rust's SQL store and manager already agree. Neither SQL implementation
produces a first page or a continuation token for another writer to resume.
Do not interpret this error as an empty page or a completed shard scan.

[Actions 53047205926](https://github.com/auenkr/temporal-rs/actions/runs/53047205926)
passed at f14f34818 using Persistence reset_fences=sql_rollback. PostgreSQL
17.5 and MySQL 8.4 each compared both stores and both managers on an empty
shard (230) and a shard with two surviving runs (220). Requests included
the scanner page size 100, size 1 with and without opaque binary input,
zero with JSON input and a negative size. The supplied bytes are probes,
not server-issued cursors. All 20 cases returned the exact message
`ListConcreteExecutions is not implemented` and left execution rows intact.

Keep the SQL scanner limitation in mind when interpreting migration checks.
The inventory-based checks in system-worker-executions-dry-run.md exercise
known execution keys. They cannot establish completeness of enumeration.
