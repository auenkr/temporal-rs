# History integration boundary: nine paired checks

The coordinator confirmed all nine pairs passed in [run 52063485929, job
160981672884](https://github.com/auenkr/temporal-rs/actions/runs/52063485929/job/160981672884)
on `32ca01df555a037ec84df8c1dd1c09223e74c85f`, using Go submodule
`6f1263af4e13f70502187053004d4680d582e043`. The integration branch
`t3/history-nine-verified` adds only documentation on top of that exact
commit. No rerun or new artifact was requested. The run's artifact is
`history-fixture-retest`; the workflow was named `History deletion`.

The runner built the shared evals first and compared Go and Rust History
against Go peers on fresh PostgreSQL pairs. The scenario suffixes under
`history_` were `task_validity`, `completion_order`, `verify_child`,
`record_child`, `sticky_loss`, `sticky_roundtrip`, `task_refresh`,
`sticky_reset`, and `mutable_poll`. A successful job required both sides,
the sole selected scenario, executable/role checks and the pair comparison.
This is not a pass for signal removal, scheduling, reapplication, direct
reset, or the M2 stale-update fix. Earlier individual compilation failures
are superseded only for this combined tree.

## Safe merge order

1. Start from the verified branch, based on `wip/m2-history-wave2` at
   `68ee3ba3`. Keep both independent selector constants (`ffcc2003`,
   `cb615ca3`). Do not merge the ten historical backports separately.
2. Integrate `wip/m2-update-close-fix` only after its own evidence is
   accepted. It shares base `68ee3ba3`. `47c209a3` strengthens the
   `speculativeTimeout` assertion in `queue_executors.go`; keep it. The
   only shared changed file is `engine/workflow_task_completion.rs` under
   `rust/crates/temporal-history/src`. Resolve `77c302f6` and `ab81709e`
   together in `respond_workflow_task_completed`: keep `located` so a
   missing execution preserves its persistence error. A loaded closed run
   returns `task_not_found()`. For a running run keep M2's `started_task`
   match, accepting version zero or equality and releasing the unmodified
   lease on stale task/version rejection to preserve pending updates.
   Do not restore `running()` here or change that shared helper globally.
   Validate the combined result with completion ordering and M2's
   `queue_executors` closing-update assertion before promoting it. The
   nine-pair result alone does not validate that resolution.
3. Downstream work diverged from `cb615ca3`, before the combined runner.
   Retain `32ca01df`'s workflow, runner and notes. After independent
   validation, take individual commits in dependency order, not a whole
   descendant tip. `c423b83f` introduces default signal removal;
   `76a392e8` adds SignalWithStart; `0fee4f2a` adds ScheduleWorkflowTask
   and changes a different function in `engine/child.rs` than the verified
   child-completion code. `c4277bd0` adds only the global ReapplyEvents
   lane and can be held separately. `0d440cbd` adds direct reset, using
   the schedule-era selector and workflow. It does not require the
   ReapplyEvents driver. Never merge the reset tip to obtain reset alone.
4. `014053f9` is an optional CHASM sibling of `76a392e8` off `c423b83f`.
   Keep it out until separately proven. Its signal workflow and CLI
   selector overlap the later default-mode changes. If accepted, preserve
   each branch's scenario, config, artifact name and Go-first check rather
   than choosing one side of the workflow wholesale.

The combined runner is branch-gated on `t3/history-fixture-retest`.
Dispatching the deletion workflow on the documentation branch would not
repeat the nine checks. No new validation is implied by this handoff.
