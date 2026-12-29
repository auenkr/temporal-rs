# Versioned routing and bounded import recovery on the combined base

Pick `b26db56d85032f2b7eb1dc16dd3e140d2e8a59f9` on `b3834b924`.
The base descends from `829fde410`. It already had the selective eager
helpers and rollout prerequisites, but lacked the three routing scenarios,
their selectors and the workflow-backed task start changes. Only the
post-`53d9a002c` routing delta from `91f8237af` was needed. The import
fixture and workflow matched `829fde410` and now match `92cde7f96`.
Do not apply those source branches again. Preserve the other dynamic config
and pin conditions in history-delete.yml and the other main.go selectors.

Both runs used pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
[Routing 52445164991](https://github.com/auenkr/temporal-rs/actions/runs/52445164991)
passed formatting and all three comparisons, swapping only History. Each
scenario checks service executables and PIDs and requires every mode on
both owners. The single routing matrix also supports manual dispatch.

| Scenario | Job | Artifact | Observed on both owners |
| --- | --- | --- | --- |
| history_wft_routing | 162237564105 | 18112314944 | Modern, legacy and precedence started event 3 at blue revision 17 with unchanged replay |
| history_activity_routing | 162237564237 | 18113856272 | Modern, legacy and equal replay retained start with record 5 to 6. Ahead and current scheduled task 6 once |
| history_activity_ramp | 162237564161 | 18112524715 | Zero and half-green chose green. Half-blue and full chose blue. Stamp 1 rejected old pickup, then start 9, completion 10 and close 14 |

[Import 52445164917](https://github.com/auenkr/temporal-rs/actions/runs/52445164917)
tested all owner and survivor pairs. Each required a single commit and exact
raw nodes [1, 3, 4, 5] after each policy, alongside existing branch,
lost-reply, rollback, overlap and successor checks.
The verify-import job 162249776742 passed and published supplemental
artifact 18113299341. Keep it separate from strict common-revision evidence.

| Owner to survivor | Job | Artifact |
| --- | --- | --- |
| Go to Go | 162237563900 | 18115105506 |
| Go to Rust | 162237564091 | 18114910558 |
| Rust to Go | 162237563633 | 18113644040 |
| Rust to Rust | 162237564000 | 18114027598 |

The default Go client policy exhausted before explicit retry. Automatic
recovery used a custom Go retry policy on the same static seed, capped at
48 attempts, 85 seconds and 96 wire calls per caller with a 90-second
deadline. No production retry defaults changed. This does not prove dynamic
client discovery or recovery from a lost commit response under that policy.
