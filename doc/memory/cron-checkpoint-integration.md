# Cron snapshots and Worker checkpoint characterization

Above `68c4f8f1d`, History `a45f314d2..261ff6184` adds optional
cron_started and cron_unlimited backfill selectors. Both default off.
The [started timeout](history-state-cron-started-timeout.md) and
[unlimited retry](history-state-cron-unlimited.md) probes were verified
on their source branches. Existing guards and cache actions remain intact.

Worker `88e097ff3..e71be98b5` adds tests, an overlay and a manual
workflow. The [checkpoint fixture](worker-batch-closing-checkpoint.md)
explains how ten successes can be reported. The strict eleven-history
gate remains open. No Worker runtime behavior changed. The manual paired
Go and Rust workflow was not part of this full matrix.

## Verification and correction

The single [full dispatch](https://github.com/auenkr/temporal-rs/actions/runs/52826624422)
at `e39ccc25e5dadfbd02a604d71f8e487ea0d83cd6` failed strict Clippy in
the new started timeout test. All other workspace steps passed.
[All eight lanes](https://github.com/auenkr/temporal-rs/actions/runs/52826624422/job/163540531916)
passed 22 scenarios per report across 23 reports and 16 configurations.
All ten artifacts were unexpired and matched that revision.

The staging branch `wip/dec30-cron-checkpoint-68c4f8f1d` now points to
`738d4e2d572851728600b1ca4648acc7d6a3d506`. The only correction removed
a redundant default update from WorkflowExecutionTimedOutEventAttributes
with both fields explicit. A separate [focused proof](https://github.com/auenkr/temporal-rs/actions/runs/52829333196/job/163534724844)
checked out that exact SHA and passed formatting, workspace Clippy with
all targets and warnings denied, 17 History remote tests and both Worker
closing-target tests. No full retry ran. Neither revision qualifies for
main dispatch reuse. Batch the correction into the next full verification.
