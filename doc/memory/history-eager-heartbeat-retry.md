# Workflow eager heartbeat timeout after owner replacement

Based on `3bba3810c`. Existing standalone timeout and workflow cancellation
cases do not exercise an abandoned, checkpointed inline workflow activity
retried by Matching. `history_eager_heartbeat_retry` uses pinned Go peers,
a 30-second heartbeat, two-minute start-to-close and two attempts. Crash
after a successful heartbeat; require the saved clock and checkpoint while
History is down and unchanged running state before the heartbeat deadline.

The second attempt must carry the same input, schedule and heartbeat details.
Check the heartbeat timeout type on its started event. Pinned Go attaches
checkpoint details to the retry delivery separately from the last failure
(`timer_queue_active_task_executor.go` returns early on retry in progress).
Reject the old inline token while attempt two is live and reject duplicate
completion. Require one linked completion, no other terminal activity event,
the workflow result and removal of the activity row. Unlike inline-only
controls this case expects Matching delivery. Actions results pending.
