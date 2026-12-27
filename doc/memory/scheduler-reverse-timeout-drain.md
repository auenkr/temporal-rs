# Reverse BUFFER_ALL: natural blocker timeout

Isolated from cancellation on `a548d76a5`. Existing `scheduler_completion`
injects a timeout failure into `CompleteNexusOperationChasm`; it tests the
receiver, not a real run timer, callback scheduling or ordered V1 drain.

`scheduler_timeout_blocker: true` selects one timed-out schedule per lane
within `scheduler_to_workflow_drain`. The default controls remain unchanged.
Go seeds a one-minute run under a one-hour execution limit with no retry
policy. After export and takeover require a standby callback before the
deadline and zero deferred targets. No worker polls or closes the blocker.
Require a TimedOut history close at or after the run deadline (1ms precision),
RetryPolicyNotSet, no successor, and one successful callback delivery.

Pinned `go/service/history/workflow/mutable_state_impl.go:1029` maps that
close to `operation exceeded internal timeout` and empty TimeoutFailureInfo,
not the StartToClose failure used internally to calculate retry backoff.
Check the exact retained failure before and after handback, full invoker
including status and event close time, two deferred targets in enqueue
order with one open across handback, stable source and legacy ownership.

Rust source inspection only: `engine/timers.rs::time_out_run` closes via
`time_out_workflow`, not workflow-task completion. The latter calls
`prepare_callback_workflow_task`; the timer path does not. The internal
callback invocation also lacks a timed-out event mapping on this base.
No production change or runtime result claimed. Cancellation runs
`52138847462` and `52139006948` are independent.
