# Activity failure limits at retry exhaustion

Source review only. In pinned Go `RetryActivity`, normal retry exhaustion exits
before `updateActivityInfoForRetries`; `respondactivitytaskfailed/api.go` records
the submitted failure. Rust `workflow/mutable_state/activities.rs` similarly
returns the `next_backoff` error before scheduling a retry, and
`engine/activity_failure.rs` uses the request failure in the terminal event.
Neither path should truncate the final payload using mutable-state limits.
Paused retryable activities take a different branch before backoff in both
implementations. Do not generalize the unpaused exhaustion expectation to them.

The namespace boundary fixture stops at a pending retry; the by-ID terminal
probe uses a non-retryable failure. Neither verifies that a deferred start
contains the truncated previous failure while the final event retains the full
new retryable failure at maximum attempts.

`t3/history-activity-final-failure-limits` adds a second pair to the existing
single build on `aa9f98c3`. With maximum attempts 2, first failures of 513 and
769 bytes exercise server wrapping and aggregate truncation respectively.
Two activities finish on the original owner and are reread after Go takeover;
two remain pending across takeover and finish on Go. Require 12 ordered checks
per leg including both pending states, exact prior and final protos, event
linkage, maximum-attempts status, empty activity map and new workflow task.
This does not test frontend blob limits, paused exhaustion or timeouts.

Prepared with CI skipped while `52067981836` was queued. No result claimed.
After queue clearance use a non-skipped push to this branch for the combined
job. Reconcile any fixes from the parent boundary comparison first.
