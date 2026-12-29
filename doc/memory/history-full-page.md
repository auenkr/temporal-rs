# Focused forward History page regression

Runtime-only pick `80767b680` on `56c947633` is the Rust change from
`ccfd5c385`. Apply once. Test-only pick `4b9b13812` adds four cases at
the WorkflowApi boundary. The in-memory shard store includes transaction
ID in its forward cursor when a page ends within versions of the same
node. This exposes physical rows in descending transaction order as SQL
does. Stale versions have distinct task IDs so full event comparisons
detect selection of an older write.

[Actions 52506946736](https://github.com/auenkr/temporal-rs/actions/runs/52506946736/job/162442800127)
passed at `c9ad34b893d51499e543458918f994b59433cd7b`. The temporary push
trigger was removed afterward. Keep the workflow and cleanup together
if integrating the manual negative control. The four tests also run
with the ordinary temporal-history library tests.

| Case | Requested size | Expected public page lengths | Old single read |
| --- | --- | --- | --- |
| Consecutive superseded pages | 1 | 2, 1, 2 | Empty intermediate page |
| Only superseded rows left | 1 | 2, 3, 0 | Extra continuation token |
| Fill a short read with whole batches | 2 and 10 | 3, 2 and 5 | First page had one event at size 2 |
| Exact limit and short tail | 2 | 2, 2, 1 | Passed |

All four passed with read_full_page_events. Switching only the engine
call back to read_history_branch in the disposable checkout reproduced
three failures. The end case allows a terminal empty page only when
the cursor is exhausted. Formatting passed. The job filtered out 496
other tests and did not rerun the broad SDK or database suites. The
separate cold PostgreSQL evidence is in temporal-sdk-split-cold.md on
the cold replay branch.
