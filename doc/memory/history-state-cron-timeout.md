# Timeout-driven cron snapshot recovery

Dispatch `history-state-backfill.yml` with `cron_timeout=true`. Both
cases run an @every 3s schedule with a two-second run timeout and no
retry policy. Leave predecessor tasks unpolled in cron-timeout. In
cron-result-timeout complete the root with its run ID, then leave the
middle task unpolled. Cancel the last run by worker command in both
cases. Native delivery stays blocked.

At Go pin 6f1263af4e13f70502187053004d4680d582e043,
`service/history/timer_queue_active_task_executor.go` checks retry
before cron while the execution deadline is still ahead. The run
timeout close retains RETRY_POLICY_NOT_SET and a new run ID.
SetupNewWorkflowForRetryOrCron carries the previous start's last
completion result and the server's start-to-close timeout failure to
the next cron start, with attempt one and positive backoff.

Rust separates this linked three-event close from IN_PROGRESS retries,
terminal timeouts and execution expiration. Existing cron root clock
checks and bypass-current writes still apply. When the timed-out
predecessor is available, the receiver reads its stored start and
close to validate the cron successor. A late timed-out middle run
checks its current child for the timeout type, schedule and retained
result. Combined retry policies and timeouts after task start remain
outside this path.

[Run 52811175943](https://github.com/auenkr/temporal-rs/actions/runs/52811175943)
on 3218f8b36 passed formatting, twelve Rust tests and all four paired
jobs. Both receivers passed both two-run orders and all six three-run
orders for each applicable case. Each receiver fetched 40 chain histories
once apiece. Only the canceled run became current. Duplicates and replay
after stale rejection preserved timeout failures, previous results,
schedule, links, attempts, branches and decoded SQL events. Stale
predecessors returned Aborted without refetch or checked SQL row changes.
