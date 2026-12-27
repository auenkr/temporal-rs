# Timeout-driven standalone retries

Base `1f748b264`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Baseline `d49d47d3b`, Actions `52121273449`: Go `161166478534` passed both;
Rust `161166478795` failed both for distinct reasons. Heartbeat failed
at eager admission with Unimplemented: `standalone activity requires
immediate dispatch without callbacks, links or retryable heartbeat timers`.
StartToClose reached attempt one but remained Started, last failure nil,
next due shown as Unix epoch (absent timestamp), instead of entering backoff.

Candidate `3314454c3` (`52121663825`), takeover `8c9b1e622` (`52122238340`)
and budget `b4bee6274` (`52122741538`) all still contain the admission guard
in `engine/standalone.rs`. They arm StartToClose and consume it via retry
backoff, but the heartbeat request cannot reach the new timer path. Both
same-owner cases run independently; the swap fixture stops on first error.
The separate admission correction permits eager heartbeat retries only;
non-eager retryable heartbeats, callbacks, links and delayed starts stay
guarded. Candidate Rust job `161167722835` passed all four focused tests
but the eval reported Heartbeat Unimplemented; the marker gate was skipped.
This is not standalone proof of StartToClose parity. Corrected comparison
uses `ca5107b47` on M7 dispatch, with independent non-fail-fast jobs per
kind and owner for same-owner, takeover and budget. Results pending.

The separate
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
