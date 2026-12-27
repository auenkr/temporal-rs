# Paused retry at maximum attempts

Source expectations, not an Actions pass. Pinned Go `6f1263af4e13f70502187053004d4680d582e043`
checks retryability first, then handles pause **before** `nextBackoffInterval`.
For a retryable failure on paused attempt 2 of 2, `MutableStateImpl.RetryActivity`
clears started state, replaces `RetryLastFailure` using namespace limits, advances
to attempt 3 and returns in-progress. No terminal event should be appended yet.
This differs from the unpaused maximum-attempt comparison and from the existing
heartbeat probe, which pauses attempt 1 of 5 and later succeeds.

Ordinary `workflow.UnpauseActivity` without resets removes pause metadata and
regenerates the scheduled retry. `RegenerateActivityRetryTask` passes nil to
`updateActivityInfoForRetries` at the same attempt. Thus the stored failure
should clear, not reappear on the deferred attempt-3 start. A retryable failure
on unpaused attempt 3 should now hit `currentAttempt >= maxAttempts`, preserve
the full final payload and schedule a workflow task. Rust has corresponding
branches; no runtime mismatch or production change is claimed.

The `history_activity_paused_final` selector replaces a 384-byte first failure
with 513 bytes (exclude the old size: per-item wrapper, not aggregate overflow)
or 769 bytes (aggregate truncation). Each runs with unpause on the original
owner and on Go after takeover. Check 16 records per leg: four paused, two
paused rereads, four unpaused and six terminal observations. This excludes
attempt resets, nonretryable failures, timeout handling and stamp overrides.

`t3/history-activity-paused-final-limits` builds on `da25e881`. CI deferred
pending parent `52067981836`. Reconcile parent findings first, then use only
this tip for one shared build and three isolated pairs, not separate dispatches.

## Retry-stamp dependency check

Coordinator confirmed four-pair run `52067240680` passed on `2f4296fd`
including enabled retry stamps. The separate three-pair failure-limit workflow
uses `config/activity-failure-limits.yaml` for all three selectors. Neither
the file nor the runner enables `system.enableActivityRetryStampIncrement`.
Pinned Go and Rust default to false; the paused comparison checks attempts,
retention and history, not an enabled stamp increment. The stamp pick is
therefore intentionally absent, not required for these cases. For a future
enabled variant include `48063ca8`, retaining both settings groups in the
History factory. Parent run `52067981836` is still pending; no dispatch.
