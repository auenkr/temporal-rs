# Superseded third-fork finalization

## Replacement-first concurrent comparison

The existing 52345671136 comparison finalizes the old token only after
publication. On 43eaf229c the isolated SUPERSEDED_RACE case pauses the
replacement transaction after its execution insert. A separate retry-disabled
connection submits the original v31 token with no batches. Require outbound
payload observation, both calls outstanding, the advisory lock held, no
visible execution or current pointer and unchanged staged tree and node
digests before release. This establishes overlapping calls, without
claiming a specific server lock wait or testing the opposite arrival order.

Only the replacement may return empty success. Require the original to
return nil response and AlreadyExists with the pinned duplicate message.
Check the tree and node digests across publication. After restart retain
the sequential rejection and compare execution, pointer, five trees and
nine nodes before and after it. Reload again to verify both physical
event-5 forks, four logical histories and SQL 6/31/31.

Actions [52351981063](https://github.com/auenkr/temporal-rs/actions/runs/52351981063)
passed at b4ed07947 on t3/history-import-superseded-race. The focused
workflow required Go → Go, Go → Rust, Rust → Go and Rust → Rust to pass
the overlap, cold fork and sequential rejection markers, SQL 6/31/31 and
raw node IDs 1,3,4,5. This covers replacement-first ordering only.
No production changes.

At M2 16ab45feb the import workflow, fixture and engine still matched
43eaf229c. The receiver already has the sequential check from 414e2732f.
For integration use the same tested fixture with SUPERSEDED_RACE=true
on the existing stale-third invocation and require its overlap marker.
Keep the separate seven-node sibling race unchanged. The focused branch
guard alone does not enable this case on another branch.
The integration patch uses that existing invocation without adding a job.
The fixture matches b4ed07947. The receiver workflow was not rerun.

Extend the existing stale-third invocation on `f4dc055d7`, not a new suite.
Save the original v31 replay token before resuming v21. After publishing
the replacement v31 branch, restart on the other owner and finalize the
original v31 token with no batches. Unlike a lost reply, the losing token
names a different physical branch for the same logical events.

Pinned Go `transaction_manager_new_workflow.go` returns `ErrDuplicate` for
the same current run. Expect `AlreadyExists: duplicate task, completing it`
and no response. Compare execution and current-pointer rows, five tree rows
and nine node rows before/after, then restart for replacement-token and
raw history checks. This is sequential, not a simultaneous lease race.

Actions `52168122727` at `f4098f760` passed Rust→Rust `161316578085`,
Rust→Go `161316578348`, Go→Go `161316578351`, and Go→Rust `161316578359`.
All four rejected the superseded token with the exact status and message
above and no response. Execution, current pointer, five tree rows and nine
node rows were unchanged. After restart, the replacement remained current
and all four logical histories and both physical event-5 forks were intact.

Pick `f4098f760` after `f4dc055d7` or equivalent stale-third coverage.
Retain both marker checks on the same stale-third log, separate from the
sibling lease race. No production change or additional suite is required.

## M2 integrated verification

[Actions 52345671136](https://github.com/auenkr/temporal-rs/actions/runs/52345671136) passed at 414e2732f for Rust→Go (161900008899), Rust→Rust (161900009130), Go→Go (161900009235) and Go→Rust (161900009250). Each stale-third invocation required both the cold branch check and the superseded AlreadyExists check. The seven-node sibling race and eight-node ordinary publication remained independent. Superseded finalization was sequential after publication.
