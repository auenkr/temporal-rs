# Continue-As-New run timeout backfill

Dispatch `history-state-backfill.yml` with `timeout_tail=true` to compare
Go and Rust receivers with native history delivery blocked. The last
Continue-As-New command sets a two-second run timeout within the original
two-minute execution deadline. Leave the final task unpolled. Only the
last run gets the short timeout so intermediate runs can continue normally.

At Go pin 6f1263af4e13f70502187053004d4680d582e043,
`service/history/timer_queue_active_task_executor.go` checks execution
expiration before retry and cron backoff. While the execution deadline
is still in the future, `MutableStateImpl.GetRetryBackoffDuration` returns
`RETRY_POLICY_NOT_SET` when the run has no policy. Expiration of the whole
execution instead leaves `TIMEOUT`. A retry or cron continuation would
also require a new run ID.

[First comparison](https://github.com/auenkr/temporal-rs/actions/runs/52786139248)
passed Go but exposed a Rust rejection on the first timeout. Go enforces
`WorkflowIdReuseMinimalInterval` in `workflow/mutable_state_impl.go`,
so a fast continuation had about 980 ms of first-task backoff even
without an explicit delay. Its start, schedule and timeout arrived in
three separate batches. Both initial schedule layouts now select the
same timeout validation after the schedule.

The Rust remote snapshot path accepts Start and WorkflowTaskScheduled,
then WorkflowExecutionTimedOut at event 3, only for a workflow-initiated
successor at attempt one without a retry policy or successor link.
The close must report RETRY_POLICY_NOT_SET and no new run. Roots,
retry-initiated tails, started tasks, execution-wide
timeouts and linked timeout closes remain outside this path.

[Focused run 52787586039](https://github.com/auenkr/temporal-rs/actions/runs/52787586039)
passed on 39ce3bd27 for both receivers, including formatting and the
focused Rust tests. Both two-run orders and all six three-run orders
fetched each of 22 chain histories once per receiver. No predecessor
became current before the tail arrived. Duplicates preserved branch,
attempt, links and events. Stale predecessor delivery returned Aborted
without changing checked SQL rows or refetching. Full replay retained
the timed-out current run in all eight orders.
