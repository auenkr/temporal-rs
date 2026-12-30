# Non-cron run timeouts with an outstanding workflow task

At Go pin `6f1263af4e13f70502187053004d4680d582e043`, the active run
timer in `service/history/timer_queue_active_task_executor.go` allocates
a successor only when there is a retry or cron continuation. It calls
`workflow.TimeoutWorkflow` even when that ID is empty. In
`service/history/workflow/util.go` this force-closes the outstanding
task before adding the timeout. The task failure alone says nothing
about whether another run follows.

Rust now accepts that five-event shape on non-cron run timeouts.
The task must reference schedule 2 and start 3, and the final batch
must pair FORCE_CLOSE_COMMAND with the timeout. The close validator
still matches the successor ID and retry state to the snapshot.
Start identity, retry ancestry and current owner checks are unchanged.
Execution expiry, early cutoff and listed non-retryable timeouts after
task start remain outside this change.

Dispatch `history-state-backfill.yml` with `timeout_started=true`.
Hold the polled Go task until run timeout, using equal task and run
timeouts so the earlier run timer wins. The four fixtures cover
standalone and retrying roots, Continue-As-New terminal timeouts,
a retry that completes successfully and retries that exhaust their
policy. The four-run exhaustion fixture uses forward and reverse
delivery. The shorter chains exercise every order.

[Actions run 52826337712](https://github.com/auenkr/temporal-rs/actions/runs/52826337712)
on `a5f395a93` passed formatting, 17 Rust tests and all eight paired
jobs. Each receiver checked 31 delivery orders and 89 run histories.
Duplicate snapshots preserved branch identity without another fetch.
Every stale replay returned Aborted and left storage and ownership intact.
