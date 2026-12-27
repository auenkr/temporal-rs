# Timeout-driven standalone retries

Base `1f748b264`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Baseline `d49d47d3b`, Actions `52121273449` pending. The separate
`standalone_timeout_retry` selector keeps Go Frontend, Matching and Worker
and varies only History. It does not perform failure-driven ownership swaps.

Go `chasm/lib/activity/tasks.go` calls `tryReschedule` with a bare timeout
failure. `applyTimedOut` in `statemachine.go` attaches the previous attempt
failure as the cause and the latest checkpoint only at exhaustion. The
previous attempt's complete time survives the next pickup: use the running
phase and current stamp to recognize timers, not a nil complete time.

The candidate reuses `schedule_standalone_retry` and the existing CHASM
dispatch path. Retire obsolete logical timers on scheduling and arm both
applicable timers on the next Matching start. A duplicate start does not
re-arm. Scope: eager-origin activities; no new queue handler or swap code.

Both cases require attempt two scheduled at first completion plus ten
seconds, exact prior failure, stamp two delivered no earlier than due,
checkpoint propagation, terminal timeout with cause, stale completion
NotFound without CHASM mutation, and five seconds without another task.
Rust controls also cover stale timer replay and retry at the schedule-to-close
boundary. Do not infer unrestricted retry or ownership coverage from these.
