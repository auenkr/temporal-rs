# Execution deadline snapshot recovery

Use `execution_expiry=true` on `history-state-backfill.yml`. The two
focused cases use Go timers with native delivery blocked. In
`expire-retry` a four-second run timeout precedes a shared execution
deadline of 2, 7 or 13 seconds for one, two or three runs. The retry
limit always allows one more attempt. In `expire-continue` the root
and any workflow-initiated successors share a five-second execution
deadline without a retry policy. Only the final run is left unpolled
in this second case.

At Go pin 6f1263af4e13f70502187053004d4680d582e043 the execution
timer in `service/history/timer_queue_active_task_executor.go` calls
TimeoutWorkflow with TIMEOUT and no successor. The run timer also skips
retry and cron when the execution deadline has passed. The workflow
start logic caps the run deadline at the execution deadline. A retry
whose backoff would exceed a future deadline can also report TIMEOUT,
so the close enum alone does not establish execution expiration.

Rust requires a terminal three-event timeout, matching run and execution
deadlines, a close at or after the deadline, and agreement between
the start and close events and snapshot timestamps. Retry and continuation
identity checks remain in force, including the one missing intermediate
retry when the expired third run arrives first. Cron, started tasks and
early retry cutoff remain outside this case.

[Run 52799087503](https://github.com/auenkr/temporal-rs/actions/runs/52799087503)
on 52bb8da2a passed formatting, nine Rust tests and all four paired
jobs. Each receiver covered 18 cases and fetched 46 chain histories
once each. Both modes passed the singleton, both two-run orders and
all six three-run orders. Only the expired run became current.
Duplicates and replay after stale rejection retained the shared
execution deadline, close times, attempts, links, branches and decoded
SQL history. Stale delivery returned Aborted without a refetch or
changes to the checked SQL rows.

## Expiry with a started workflow task

Use `expiry_started=true` for the same two chains with an outstanding
task. At the same Go pin, `TimeoutWorkflow` in `service/history/workflow/util.go`
force-closes the started task before recording the execution timeout.
The fixture holds the task token and checks the references to schedule 2
and start 3, the FORCE_CLOSE_COMMAND cause, and the TIMEOUT close at
event 5 with no successor. Compare the deadline to the final event time.
Event 3 now records the task start.

The Rust five-event guard admits actual expiry while excluding early
retry cutoff and listed non-retryable timeout types. The run deadline
must match the execution deadline, with the close at or after it.
The fetched start and close timestamps must match snapshot metadata.
Existing ancestry and current-run selection checks still apply.

[Run 52828306760](https://github.com/auenkr/temporal-rs/actions/runs/52828306760)
on `dd9e16b55` passed formatting, 17 Rust tests and all four paired
jobs. Both receivers verified 18 orders and 46 run histories each.
Duplicate delivery did not refetch history. All stale replays returned
Aborted without changing storage or displacing the expired current run.
