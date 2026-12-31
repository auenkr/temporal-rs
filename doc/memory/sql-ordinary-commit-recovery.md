# Ordinary workflow retry after a mutable-state commit abort

[Actions 53043155448](https://github.com/auenkr/temporal-rs/actions/runs/53043155448)
passed at 0aa6e5db4 with `reset_fences=sql_rollback`. PostgreSQL 17.5 and
MySQL 8.4 each passed four mixed retries against pinned Go 6f1263af4e13.

Ordinary UpdateWorkflowExecution appends history before the shard-locked
transaction. Go's test Tx.Commit wrapper identifies that transaction by its
shard lock. The Rust test scopes ABORT_UPDATE_COMMIT to one update future
and checks the operation in Tx::finish. Both explicitly roll back after all
mutable-state writes succeed and inject a commit error mapped to Unavailable.
This models a definite abort. It does not simulate a server crash or an
ambiguous acknowledgement after commit. Guarded writes are outside this case.

Shards 170 and 180 are single Go writes for an update and Continue-As-New.
On 171 and 181 Go aborts and Rust retries. On 172 and 182 Rust aborts and Go
retries. A separate observer verifies the original execution and pointer,
no requested signal or replication task, and the same history as the clean
commit before raising the shard range from 10 to 11. The retry uses the
same request at record version 2 over stored version 1, changing only the
range. Both directions converged on identical execution, current pointer,
history node, history tree, requested signal and replication task rows.
The previously appended history was reused without duplicates. Each retry
published exactly one signal request and one replication task.

## Successful ordinary update with a lost reply

[Actions 53044003002](https://github.com/auenkr/temporal-rs/actions/runs/53044003002)
passed at 96856229b on PostgreSQL 17.5 and MySQL 8.4. Shard 190 holds a
single Go write. Shard 191 replays Go against Go, 192 replays Go's write
in Rust and 193 replays Rust's write in Go. The workflow stays running.
There is no successor. The existing lost-reply hooks retain their historical
Continue-As-New error text but target the successful mutable-state commit
of UpdateWorkflowExecution. They simulate Unavailable after a real commit.

An independent connection compared all six tables with shard 190 before
moving the range from 10 to 11 and again after replay. Each case retained
one requested signal ID, one history node and one replication task. Every
replay matched Go's WorkflowConditionFailedError message, next event ID 7
and stored version 2 (expected 1). The new owner cannot infer from the
initial Unavailable alone whether the write needs to be applied. The abort
cases above allow a successful retry, while this replay sees the committed
version and fails its condition without duplicating effects.
