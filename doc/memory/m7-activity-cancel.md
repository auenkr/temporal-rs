# M7: cancellation of a running activity

Branch `t3/claude-m7-activity-cancel`, made from `6141ab8c` (the DLQ services, kept as they are) and `main` at `2a69673e`.
Registration of workers belongs to M3; nothing here touches it.

## What is compared

`evals/worker/testdata/activity_cancel_test.go`, `TestActivityCancel`, a step of its own in `worker-compat.yml`.
It needs nothing from the DLQ tests. All of it runs with History in Go and with History in Rust.

- **calls**: the test is the worker, so the order of the calls is fixed. The answers, all events and the
  commands on the worker's control queue must be the same on both, except for times and random IDs. Cases:
  canceled, completed or failed after the request, completed or failed before it, not started, two
  activities, requested twice, unknown activity, request and end of the run in one workflow task.
- **race**: 30 rounds of the request and the completion at the same moment. Either order is right, but
  neither may be lost.
- **go-worker, rust-worker**: the Go SDK and the official Rust SDK
  (`rust/crates/temporal-worker/examples/activity_cancel.rs`). The activity never sends a heartbeat, so
  only the command can stop it. `wait` ends canceled, `ignore` completes in spite of it, `race` ends at
  about the moment of the request. Each history is replayed by its SDK, and a new worker answers queries on it.
- **swap-go-go, swap-go-rust, swap-rust-go**: the History service is replaced before the request, or between the
  request and the answer of the activity.

## Found and fixed

After a failed workflow task, GetWorkflowExecutionHistory of Rust History left out the scheduled and
started events of the next attempt, which are not written yet. It now adds them to the last page, for a
speculative task too, unless the caller is the CLI or the UI or
`history.sendTransientOrSpeculativeWorkflowTaskEvents` is off. As in Go, the last page also gets the
events that were written while the client read the pages before (`append_latest_events` in
`temporal-history/src/engine/history.rs`). The pagination comparison below covers that second part.

## Good to know

- After a restart of History the worker can get the same command again: Go to Go does it too, because the
  state of the queues is saved only now and then. The swap tests accept identical repeats.

- SDKs find the activity by the bytes of the task token in the command, so equal fields are not enough.
- The official Rust SDK names its control queue in polls only after it has described the namespace, a
  moment after `Worker::new`. The example waits for `worker_control_task_queue_enabled` before it polls;
  activities started earlier learn of the cancellation only by heartbeats.

## Checks

- Worker compatibility, run 51734229092 on `f50f1d1b`: passed, all of `TestActivityCancel` and the DLQ,
  schedule, drainage and batch comparisons that were there before.
- CI, run 51734225356 on `f50f1d1b`: passed, with the general evals.

## Integration with main 919987de

Preserve the DLQ and activity_cancel examples and the original Worker gates. TestActivityCancel now reads a partial page with a nonempty continuation before committing a cancellation request and activity cancellation, or before completing a workflow after cancellation. Each case drains the original token and requires exact protobuf equality with a fresh contiguous history, including the expected open or closed state. The normalized histories and control commands are compared across Go and Rust History. The workflow explicitly requires both pagination cases and both SDK worker cases on each History implementation.

## Integration evidence

On fb927954b7862550eaed1954a2919fb0a17ff963, [Worker SDK job 159963914613](https://github.com/auenkr/temporal-rs/actions/runs/51744657849/job/159963914613) measured the same counts on each History service. Running workflows grew from 8 to 13 events over three pages. Closing workflows grew from 14 to 16 events over five pages. Both histories matched fresh reads and the normalized Go results. All four History and SDK worker combinations passed replay and queries from a fresh worker. Go to Go, Go to Rust and Rust to Go History swaps passed. TestDLQHistory, both TestDLQTakeover runs and both TestDLQJobs runs passed.

CI 51744657991 including the service comparison matrix passed. The other five workflows for formatting, client interop, History CHASM, shard compatibility and Frontend interop also passed. The scanner and global registration integration is separate.
