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

## Existing execution at MaxInt64

[Actions 53042339425](https://github.com/auenkr/temporal-rs/actions/runs/53042339425)
passed at 17723118a on PostgreSQL 17.5 and MySQL 8.4. Shards 140/141,
150/151 and 160/161 repeat the three paths above with MaxInt64 already
stored. Each side rereads its own version before each of two attempts.
The fixture applies the signed increment and calls the real SQL stores.
The Rust transaction test separately exercises the increment at close.

Both attempts returned Unavailable on every path. The requested MinInt64
cannot be decremented by the SQL predicate without overflowing BIGINT.
Neither execution data nor the current pointer changed, and no successor
was inserted. Reloading and retrying cannot advance an exhausted version.
The successful correction on shards 110–131 requires a lower stored version.

Ordinary Go and Rust retained one history node for update, or two nodes and
one tree for continuation. The repeated write did not duplicate those rows.
Guarded Rust continuation retained zero nodes and zero trees on both attempts
because its history writes share the failed transaction. Keep this deliberate
difference from ordinary Go when comparing durable state.
