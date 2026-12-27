# VerifyFirstWorkflowTaskScheduled after delayed-start rebuild

The existing history_task_refresh checks a ten-minute delay before and after
History replacement but terminates without rebuilding or waiting for expiry.
The repair fixture rebuilds pending/closed runs, not this unscheduled state.
The separate ScheduleWorkflowTask probe explicitly schedules a child instead.

Based on 027c447c. Only the dedicated delayed_rebuild caller opts into this
short path of history_task_refresh (artifact history-task-refresh). No repeat
of transfer refresh, replication or the ten-case suite. Go 6f1263af baseline
and Rust History each rebuild one delayed start, then hand off to fresh Go
History with peer PIDs unchanged. Require explicit/current typed not-ready
before and after the sole rebuild write and after takeover. Verify the same
SQL execution time, version histories and no verification writes. Let the
90-second backoff expire naturally, require OK while schedule 2 is pending,
then complete once and check all five linked events. This tests persisted
outcomes, not exactly-once physical timer delivery or Rust timer processing.
Disposable Actions only; result pending.
