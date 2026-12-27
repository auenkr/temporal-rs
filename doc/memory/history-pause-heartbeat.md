# Pause during a live heartbeat and a retryable failure

Separate branch off `e231246034b62622dc81a483d11d4c3ea3bac3c4` (by-ID run
`52059431782` reported passed). The independent admin run `52059086478` also
passed according to the coordinator. Neither result verifies this scenario.
The admin fixture pauses after failure; the new fixture pauses before failure.

`history_pause_heartbeat` runs once on disposable PostgreSQL for all-Go and
once with only Rust History. The same pinned Go Frontend receives public
worker calls, Matching supplies real attempt tokens and History is queried
directly for database state. No forced-completion fixture runs here.

1. For each of two workflows, heartbeat attempt one, pause, heartbeat with
   the paused flag, unpause and heartbeat on the same token without the flag.
   Pause again, heartbeat, then fail retryably with distinct final details.
2. Go `RetryActivity` clears the start metadata and increments the attempt
   while paused without dispatching it. Require the persisted retry failure,
   final heartbeat, pause request ID and cleared start metadata on both sides
   of ownership change. The retry policy's normal initial delay is one hour.
3. Go resumes one workflow preserving heartbeat data. The original History
   owner resumes the other with `ResetHeartbeat`, clearing data and timestamp.
   Both must deliver attempt two within a bounded poll, with the expected
   heartbeat payload. A late attempt-one heartbeat must return typed task
   NotFound without replacing progress. Accept new progress and complete.
4. Go reopens both workflows and must see only the final activity attempt,
   its linked completion and a follow-up workflow task.

These are ordered in-flight transitions, not simultaneous RPCs or a claim
about timer firing under load. The reset and retention cases use different
resume owners; the Go baseline follows the identical restart sequence.
When integrating with the later stack, keep this scenario's selector and
History-only matrix route alongside the other focused activity scenarios.
