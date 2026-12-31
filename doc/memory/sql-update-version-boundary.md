# SQL workflow update record version boundaries

Pinned Go 6f1263af4e13 closes mutations and snapshots in
`service/history/workflow/mutable_state_impl.go`. It leaves legacy version
zero alone and increments any other signed record version. At MaxInt64 Go
produces MinInt64. Rust transaction close now uses `wrapping_add` so overflow
checks cannot panic before the store sees that request. This concerns the
mutable-state record version, independent of the workflow failover version.

Dispatch Persistence with `reset_fences=sql_rollback`. The history unit case
runs once on the PostgreSQL leg and checks zero, MaxInt64-1 and MaxInt64.
The two SQL legs independently seed matching Go and Rust executions at
MaxInt64-1. They submit an invalid MinInt64 request, then correct only the
requested version to MaxInt64. This tests a recoverable malformed request.
It does not imply a version beyond MaxInt64 can be persisted.

Shards 110/111 exercise ordinary updates, 120/121 Continue-As-New, and
130/131 guarded Rust Continue-As-New against ordinary Go. Compare executions,
current pointers, history nodes and trees after both attempts. Ordinary
writes append history outside the transaction. The guarded continuation
must roll back its histories too. The corrected retry reuses the same
history batches and must converge on the Go rows.

[Actions 53041678188](https://github.com/auenkr/temporal-rs/actions/runs/53041678188)
passed at 25978410d. PostgreSQL 17.5 and MySQL 8.4 each matched all three
Unavailable failures and all three corrected commits, including the guarded
history rollback above. The Rust transaction boundary test also passed.
