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
Actions results pending.
