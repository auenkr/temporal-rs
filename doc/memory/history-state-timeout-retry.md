# Snapshot backfill after a continued run times out and retries

Dispatch `history-state-backfill.yml` with `timeout_retry=true`. This
selects all six orders of a three-run chain. The worker continues the
root with a four-second run timeout, one-second initial retry interval
and maximum two attempts. Leave the middle task unpolled. Complete
the retry after its backoff. Native history delivery remains blocked.

At Go pin 6f1263af4e13f70502187053004d4680d582e043,
`service/history/timer_queue_active_task_executor.go` allocates the
retry ID before TimeoutWorkflow. The close at event 3 carries
IN_PROGRESS and that ID. In `workflow/retry.go`,
SetupNewWorkflowForRetryOrCron carries the input and policy forward,
increments the attempt and records the start-to-close timeout failure.
The first run ID remains the original workflow's ID.

Rust accepts a linked timeout only on a workflow-initiated continuation
at attempt one with a retry policy that allows another attempt. The
close must match the snapshot's successor ID. When the retry is present
first, check its start while walking current ancestry. When the timed-out
run is present first, check the retry start against the stored predecessor.
Both paths require a retry at attempt two with a timeout failure of type
START_TO_CLOSE. Linked runs bypass current. The no-policy terminal case
still requires an empty successor and RETRY_POLICY_NOT_SET. This change
does not enable linked timeout roots, cron continuation, timeouts after
task start or subsequent retry timeouts.

[Focused run 52789217542](https://github.com/auenkr/temporal-rs/actions/runs/52789217542)
on b0321d7e2 passed formatting, six Rust tests and both receivers.
Each receiver fetched 18 chain histories once apiece. In every order,
the completed retry was the only current run once delivered. Duplicates
kept events, links, attempt and branch identity. A stale middle snapshot
returned Aborted without changing checked SQL rows or refetching.
Replaying the entire chain retained the retry as current.
