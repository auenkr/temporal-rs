# SDK checkpoints: timeout versus explicit failure

Source inspection only. Neither SDK control (`52075747348`, `52076130929`) exercises heartbeat expiry. In `history_activity_sdk_checkpoint.go`, each writer waits for durable progress, pauses, then releases the handler to return an error. The timeout-first RPC fixture (`history_activity_timeout_first.go`) checks retry progress but not paused reset or SDK decoding.

Go `service/history/workflow/timer_sequence.go:188` and Rust `workflow/timer_sequence.rs:47` skip paused activities, even when started. Replacing the handler error with silence after pause cannot reliably produce attempt two. A previously queued timer is not proof of an accepted timeout. Explicit failure may supply fresh last-heartbeat details (Go `api/respondactivitytaskfailed/api.go:89`, Rust `engine/activity_failure.rs:122`); expiry uses already persisted progress. Both timer paths retry before attaching details to terminal timeout history (Go `timer_queue_active_task_executor.go:311`, Rust `workflow/mutable_state/timers.rs:99`). No implementation divergence established.

Distinct observable checks, not run:

1. Pause a started, silent SDK handler after a confirmed heartbeat. Past the heartbeat deadline, require the same started attempt, progress and timestamp, with no terminal timeout. Keep start-to-close and schedule-to-close well outside the observation window. This tests suppression, not a retry.
2. For a real timeout, record once and return SDK `activity.ErrResultPending` without completing the token. Stop the worker after confirming persistence. Leave unpaused until durable attempt two in long backoff with a HEARTBEAT timeout failure, unchanged heartbeat payload/time and no terminal timeout event. Pause before dispatch, reset with KeepPaused and toggle only ResetHeartbeat. Transfer to Go while reset flags are pending, verify them before unpause, then check replacement attempt one via SDK: decode original versus HasHeartbeatDetails false. Verify new progress independently. Reject a missed backoff window rather than count it as clearing.

This ordering separates timer-driven retry from worker shutdown errors and tests deferred reset consumption by the new owner, unlike takeover after replacement. It does not assert physical timer deletion.

## Isolated comparison on `046cb004`

`sdk_expiry` uses three independent queues per leg. All writers return `activity.ErrResultPending` and stop after durable progress. The first pause must finish before the server heartbeat deadline; the same started request and progress must remain at least five seconds past it. Both other attempts must reach persisted HEARTBEAT failure and future attempt-two backoff before pause. The original owner prepares both paused resets. One Go takeover must preserve both deferred states before either unpause. The SDK completion results must decode as `1:original` and `1:absent`, with absence checked via HasHeartbeatDetails. Expect seven matching observations per leg. New progress after replacement is covered separately by the explicit-failure fixtures.

Submitted once via a notes-only push from `6d184d287e2678c6b695bdb12dc6528172477e81` after retention `52075747348` and clearing `52076130929` passed. Expiry results pending.
