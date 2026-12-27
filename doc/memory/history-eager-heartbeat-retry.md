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
controls this case expects Matching delivery.

Actions `52178190275` at `4aa92a7323308a4f88bb91853ebc6d946559af04`
passed job `161349132881`, artifact `18003812736`. Go→Go, Rust→Go and
Go→Rust each logged `recovered checkpoint timeout=Heartbeat attempt=2 stale=NotFound duplicate=NotFound terminal=1`
exactly once. All three recovered before the deadline and delivered the
saved checkpoint on attempt two. Only that attempt completed. No production
change was needed. This run did not exercise Rust→Rust, lost grants or
cancellation, and does not establish exact timer firing latency.

M2: pick `4aa92a732` after `3bba3810c` or equivalent. Preserve the distinct
completion, cancellation and retry selectors and their marker checks in
the shared workflow. Only the retry selector ran at this revision.
