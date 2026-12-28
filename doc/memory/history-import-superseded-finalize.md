# Superseded third-fork finalization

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
