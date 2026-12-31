# Late SQL conflict resolution rollback

Dispatch Persistence with reset_fences=sql_rollback. Only the PostgreSQL
17.5 and MySQL 8.4 comparison jobs run. Earlier sql_stale cases reject the
current pointer before writing. Here the pointer matches, the reset snapshot
replaces signals and clears a buffered event, and its replication task is
inserted before the current mutation or successor fails. There are no
history batches, which Go appends outside this transaction.

Go sqlplugin/mysql and sqlplugin/postgresql evaluate the requested database
record version minus one inside the SQL conditional update. At the signed
minimum a direct Rust subtraction panics with overflow checks and wraps
otherwise. The boundary case now uses the plugin's SQL expression. The
diagnostic read after a zero-row update uses Go's wrapping subtraction.
Version zero still checks the legacy next-event condition.

Both stores attempt the signed minimum, a stale legacy condition, a stale
record version, a duplicate replication task and a duplicate successor.
The fixture compares typed failures, including version and next-event
details for conditional failures, and requires unchanged rows after each
attempt on shard 100. A corrected Rust retry is compared with a clean Go
publication on shard 101 across executions, current_executions, buffered
events, requested signals and replication tasks.

[Actions 53040963205](https://github.com/auenkr/temporal-rs/actions/runs/53040963205)
passed at 0261d9708 on both engines. Pinned Go and Rust returned Unavailable
for the minimum version and duplicate task. The legacy and version conflicts
reported persisted next event 6 and version 1. The duplicate run reported
zero for both values. All five failures preserved all five tables, and
the corrected retry matched the clean Go commit on each database.
