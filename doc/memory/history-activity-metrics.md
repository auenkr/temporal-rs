# History activity metrics

`rust/crates/temporal-history/src/workflow/activity_metrics.rs` ports the activity
part of Go's `service/history/workflow/metrics.go`, plus the payload and heartbeat
counters of `UpdateActivityProgress` and the history builder, and the timeout counters
of the timer queue. Until this branch Rust History defined these series but never
recorded them.

- The attempt is captured before a retry or a made-up start changes it. A completion
  by ID before a start therefore has no attempt latency, but has a schedule-to-close one.
- Completion, failure and cancellation are recorded after the transaction, once.
  Timeouts are recorded while the timer sequence is walked, as in Go, so a failed
  write can count them again.
- The input size has the operation `RecordActivityTaskStarted`, although it is recorded
  when the activity is scheduled. This is what Go does.
- The activity type comes from the task token. The frontend does not fill it in for
  requests by ID, so those have `_unknown_`.
- A failure counts its payload only when it ends the activity; `activity_task_fail`
  counts every attempt and `activity_fail` only the last.
- Latencies are left out once time skipping has moved the workflow's clock.
- `stale_mutable_state` counts each load that is behind the token, two per request.

Paired scenario: `history_activity_metrics`
(`evals/internal/scenarios/history_activity_metrics.go`). It scrapes the History
process at 127.0.0.1:9097 and requires the exact set of series, labels and values for
the namespace. Timers are compared by number of samples only. Prometheus label
values have hyphens replaced by underscores, so names in a probe must allow for that. It covers heartbeats with
and without details, a retried and a final failure, completion by ID and by token,
cancellation, a final start-to-close timeout, a retried heartbeat timeout and a stale
token. Not covered: versioned workers, time skipping, other timeout types.

Still missing: activity metrics of the standalone (CHASM) path and of the pause, reset,
unpause and update-options requests.

## Evidence

Run `52592487896` on `dfdcb788e` passed: format, Clippy and tests of `temporal-history`,
and the start, force, metrics, by-ID and terminal comparisons. Go and Rust printed the
same 30 series. The first attempt, `52588633858` on `72f32592e`, failed on the all-Go leg
because the probe expected hyphens in label values.

`history-activity-retry-parity.yml` is manual now. It checks the format of
`temporal-history` only, because `nexus_cancel.rs` in `temporal-server` is not formatted
on main (`b4d3a0548`).
