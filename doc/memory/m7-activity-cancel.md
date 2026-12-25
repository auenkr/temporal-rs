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
- **swap-go-rust, swap-rust-go**: the History service is replaced before the request, or between the
  request and the answer of the activity.

## Good to know

- SDKs find the activity by the bytes of the task token in the command, so equal fields are not enough.
- The official Rust SDK names its control queue in polls only after it has described the namespace, a
  moment after `Worker::new`. The example waits for `worker_control_task_queue_enabled` before it polls;
  activities started earlier learn of the cancellation only by heartbeats.

## Checks

