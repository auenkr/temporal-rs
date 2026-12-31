# Reverse History at a reset fork

The Continue-As-New check at 7df90a79d used independent histories. A reset
shares a prefix. In pinned Go 6f1263af4e13f70502187053004d4680d582e043,
`common/persistence/history_manager.go` limits each reverse read to the
current branch range's exclusive end and decrements the range index when
the store cursor runs out. The outer History cursor still names the reset
run while reading its ancestor.

Use an unpolled queue and complete the first task manually. Signal once
so the original page [6,5] leaves event 4 unread. Reset at 4. Both saved
tips are 6, but the original has a completed task at 4 and the fork has a
failed task there. Save the fork's first page [6,5,4] before swapping.
The original's termination at 7 is visible only on fresh base reads.

After replacement, require the old cursor to return [4] and both cursors
to traverse [3] then [2,1] with the correct run IDs. Compare full events
against forward histories. Check fresh explicit and current lookups, reject
the old cursor with the reset run ID, and replay both cursors with a large
limit. The scope is one fork on PostgreSQL with the reset task pending.

[Actions run 53036141438](https://github.com/auenkr/temporal-rs/actions/runs/53036141438)
passed at 27867fec9. Both Go controls and Rust → Go and Go → Rust logged
shared=3 replay=ok. No runtime correction was needed.
