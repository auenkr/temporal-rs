# Activity timeout versus explicit failure retention

Source audit at `7c72d100df91cb1be34ccd914aea62509264327f`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Coordinator reported four-pair
run `52069071065` queued at that SHA. It tests explicit failures, not these
timer paths. No additional dispatch or runtime result for this audit.

## Matching source behavior

- Go `service/history/timer_queue_active_task_executor.go` (`processSingleActivityTimeoutTask`)
  and Rust `workflow/mutable_state/timers.rs` (`time_out_due_activities`) pass
  a server timeout failure to the same retry decision as a worker failure.
  The timeout input has no heartbeat payload or previous cause at this point.
  For an in-progress retry the namespace limits apply to this small failure,
  not the heartbeat. It replaces the previous failure; the old size is excluded
  from aggregate accounting. An oversized heartbeat alone cannot test truncation.
- On terminal timeout the timer adds the last heartbeat details. Go
  `MutableStateImpl.AddActivityTaskTimedOutEvent` and Rust
  `activities.rs::add_activity_task_timed_out` set the timeout cause to the
  already retained `RetryLastFailure`. A deferred start also exposes that
  prior failure. Neither reruns namespace truncation over the terminal envelope.
  In contrast `respondactivitytaskfailed/api.go` and `engine/activity_failure.rs`
  emit the submitted failure, keeping its own cause rather than injecting the
  previous attempt's failure. Both terminal paths remove the pending activity.
- A timer retry decision of `TIMEOUT` becomes ScheduleToClose with the
  no-time-for-retry message except for ScheduleToStart. Maximum attempts alone
  does not cause this rewrite. An explicit worker failure that cannot fit the
  next retry still produces ActivityTaskFailed, not ActivityTaskTimedOut.
  Both timer sequences skip paused activities, unlike an explicit response
  from an already running paused attempt.

## Separate source discrepancy

Go's single-timeout executor returns an unchanged result and nil when
`RetryActivity` returns an error. Its outer loop can continue processing other
due timers; with no changes it returns `errNoTimerFired`. Rust propagates the
retry error via `?` through `time_out_due_activities` and `process_timer` before
lease persistence. Explicit failure handlers propagate retry errors in both.
Exceeding a configured byte limit returns a truncated value, not this error.
No ordinary-input trigger or persisted divergence has been demonstrated; do
not suppress Rust errors based on this source observation alone.

## Missing comparisons

`queue_executors.go` checks SDK timeout names and event counts, not retained
protos. The four failure-limit selectors do not drive terminal timers. Future
paired Actions coverage should check:

1. Explicit first failure of 513 or 769 bytes under the 512/768 policy, then
   a heartbeat and terminal heartbeat timeout on attempt 2 of 2. Assert the
   wrapped or depth-zero prior proto on both started.last_failure and timeout
   cause, full heartbeat details, retry state and linkage. Compare the same
   prior failure followed by an explicit final failure with its own cause.
2. Reverse direction: retryable timeout with a long retry delay. Read the
   stored server failure before delivery and after Go takeover. Use limits
   derived from the serialized timeout without heartbeat, at equality and one
   byte below, and a separate pending sibling for aggregate overflow. Go's
   `TruncateWithDepth` keeps only application/server failure-info variants;
   do not assume a truncated timeout retains its typed timeout info.
3. Finish on the original owner and reread on Go; separately swap before
   starting the final attempt to avoid racing the ownership change against
   a live heartbeat deadline. Check empty pending state and one workflow task.

## Prepared comparison, not executed

`t3/history-activity-timeout-retention` prepares items 1 and 3 above in one
build with two isolated pairs. `history_activity_final_failure` now submits a
distinct worker cause. `history_activity_timeout_retention` schedules a five
second heartbeat deadline, fails attempt 1 explicitly, then heartbeats on
attempt 2 and lets the timer fire. Compare the full two-payload heartbeat
(4608 data bytes plus a tail and metadata), server timeout, retained cause,
deferred start, retry state, event links and database state. Both selectors
require 12 observations per leg: four pending, two pending rereads on Go and
six terminal reads. The second pair runs even if the first comparison fails
after a successful build. Artifact `history-activity-timeout-retention`.
The reverse direction in item 2 remains untested. No new production edits.
CI skipped pending the separate four-pair run; no pass inferred.

## Reachability of the retry-error discrepancy

Source inspection of the pinned production Go implementations found no
supported request that directly induces this error with consistent state:

- `executeActivityTimeoutTask` rejects non-running executions before the loop,
  then looks up each pending activity under the workflow lock. The single-timer
  helper skips stale attempts. `checkMutability` only rejects a non-running run.
- `MutableStateImpl.UpdateActivity` can reject a missing ID, a failing updater
  or a pause change requiring a search-attribute update. Both retry updaters
  operate on the just-looked-up ID, return nil and do not toggle pause.
  `ActivityMatchWorkflowRules` logs match/pause errors separately, not as
  `RetryActivity` errors. The concrete `TaskGeneratorImpl.GenerateActivityRetryTasks`
  enqueues a task and returns nil.
- Backoff exhaustion, cancellation, nonretryable failures and deadline expiry
  return retry states, not errors. Byte-limit overflow chooses a failure value.
  Persistence errors after timer processing are outside this suppression site.

This is not proof for corrupt state, alternate implementations or injected
faults. Keep error-path tests separate from byte-limit comparisons. No basis
to change Rust error propagation without a demonstrated runtime difference.

## Timeout-first extension to `bb8f1341`

One branch push now runs three isolated pairs in one build. The original
explicit-cause and terminal-timeout controls still require 12 records each.
The new `history_activity_timeout_first` pair uses a separate config, databases
and reports. Pinned Go constructs the first timeout without heartbeat details;
the fixture asserts its encoded size is 40 bytes before testing 40 (unchanged),
39 per failure (server wrapper) and 39 aggregate (depth-zero truncation).
The aggregate case uses one activity, not a sibling overflow. The earlier
namespace boundary pair covers multiple pending activities separately.

For each limit, heartbeat on attempt 1, allow the timer to advance to attempt
2 and check database state before polling. Compare the retained proto and
full heartbeat separately, then verify the retry delivers identical heartbeat
details. Finish explicitly with a distinct worker cause. Assert the deferred
start carries the retained timeout, the failure carries only the submitted
cause and the pending activity disappears. Three workflows finish before Go
takeover, three afterward. Require 18 records per leg (six pending, three
pending rereads, nine terminal observations). Result pending for the combined
push; no production code changed.
