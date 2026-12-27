# Superseded retry timer after reset

Existing admin/reset cases reschedule an hour-long backoff and finish before its original deadline. The overdue suite has a single retry and a close deadline, not two retries for the same attempt. The paused token test examines worker requests, not timer delivery. No existing pair found that crosses the superseded deadline with a waiting worker.

Go `executeActivityRetryTimerTask` and Rust `prepare_activity_retry` compare stamp and attempt. Reset during backoff increments the stamp and immediately schedules attempt one. With the default retry-stamp policy, failing that replacement with a longer `NextRetryDelay` leaves two different stamps for attempt two. Attempt number alone cannot distinguish the rows. Logical cancellation does not require physically deleting the old row at reset.

The isolated `reset_timer` pair starts both workflows on the implementation under test. One uses 20s then 40s backoff; the second uses 85s then 105s and crosses Go takeover before either deadline. Require both timer payloads in SQL after reset and before observation, a registered worker before the old deadline, unchanged persisted attempt two five seconds past it, then a public delivery with the replacement schedule and no early server start. Complete via SDK and check both terminal histories on Go. Six normalized records per side. Only Matching partition counts are overridden; no stamp setting changes.

This checks externally visible suppression across the old deadline. It does not prove when the executor read, ignored or deleted the old row, or which internal task caused a start. Insufficient registration or timing margins fail the fixture. Submitted once for isolated Actions comparison from `62b89e08c8470e93cb3019d3d9fc423f56cd2291` on `069c3cb6`.

Actions run 52074873299 passed at `ce4630eab466c0b0569d430c7f038585110c3ad6` for all-Go and Rust History with Go peers. The combined-suite candidate on `3a4f423d` uses the same scenario and per-mode partition overrides, not a new integrated run. No claim about physical timer cleanup or universal race exclusion.
