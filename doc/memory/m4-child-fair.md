# Fairness backlog handoffs on December 26, 2026

`wip/m4-child-fair` extends `5611b00b` using Go pin `6f1263af4e13f70502187053004d4680d582e043`. Dispatch Evals with auto services, three iterations and `build_fair`. The separate `build_child` selector keeps priority queues on their original config. Only Matching is replaced.

The fairness config enables `matching.enableFairness` on the disposable two-partition cluster. Start workflows with two alternating fairness keys until both partitions have stored tasks. Require `tasks_v2` for every row, validate SQL pass and ID against `AllocatedTaskInfo`, and compare the complete stored snapshot before and after replacement. The priority control requires `tasks` and zero pass. Both paths check namespace, encoded build and partition keys, workflow/run identity, first delivery through partition 1 and SDK completion.

Go `service/matching/fair_level.go` orders levels by pass, then task ID. Read `task_queues_v2` for the exact physical key and compare `subqueues[0].fair_ack_level` with the greatest stored pair. Require zero backlog on every subqueue and its top-level copy, plus zero rows strictly beyond the persisted acknowledgment. Acknowledged rows may remain until garbage collection. Priority retains its own `task_queues` scalar ack check. Neither path infers ownership from the mere existence of a metadata row in a migration store.

## Fairness results

Actions `51923143204`, job `160534943004`, passed at `858ee50a`. All 36 partition checks matched the observed high pair exactly and had zero remaining backlog. The highest observed pair was (4000, 8) on child 1 after Rust → Rust. All 81 tasks survived replacement unchanged and completed on first delivery.

| Matching transition | Replacements | Root | Child 1 | Completed |
| --- | ---: | ---: | ---: | ---: |
| Go → Go | 9 | 16 | 20 | 36 |
| Rust → Rust | 3 | 7 | 11 | 18 |
| Rust → Go | 3 | 6 | 6 | 12 |
| Go → Rust | 3 | 6 | 9 | 15 |

The random split differs by queue. This checks sequential ownership of existing fairness queues on PostgreSQL. It does not measure scheduling shares, simultaneous hosts or live changes between priority and fairness.

## Priority regression

Actions `51924739802`, job `160540021492`, passed `build_child` on the same `858ee50a` code. Nine Go controls completed 36 tasks and three replacements in each candidate direction completed 40 tasks. All 35 root writes and 41 child writes survived and completed on first delivery. All 36 priority lease checks reached the stored task ID or beyond with zero backlog.
