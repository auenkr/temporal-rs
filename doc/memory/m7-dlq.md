# DLQ workflow of the system Worker (M7 rolling handoff)

Branch `t3/claude-m7-worker-dlq-workflows`, based on a80f8b3e. CI does not start by itself there: use
`gh workflow run lock.yml --ref <branch>` (formats, commits, starts CI) and `worker-compat.yml`.

## Status

- Port written in `rust/crates/temporal-worker/src/dlq.rs` and `src/dlq/`. Nothing has been compiled
  yet: see Checks.
- Next: live comparison `evals/worker/testdata/dlq_test.go`.

## Files

- `src/dlq.rs`: workflow `temporal-sys-dlq-workflow`, query `dlq-job-progress-query`, options.
- `src/dlq/activities.rs`: `dlq-delete-tasks-activity`, `dlq-read-tasks-activity`,
  `dlq-re-enqueue-tasks-activity`.
- `src/dlq/json.rs`: tasks in the form that `encoding/json` gives to a slice of messages.
- `examples/dlq.rs`: isolated worker and replayer. It refuses system namespaces.

## Registration (for M3)

- `dlq::register_workflow` and `dlq::register_activities` on the default system worker queue, caller
  type background high.
- `dlq::register_activities` alone on a second worker for `temporal-sys-dlq-activity-tq`, with
  `run_activities_as(dlq::activity_caller())` (preemptable).
- `Dlq::history` is the routed history client, `Dlq::admin` is `clients.admin(cluster)`.
- Nothing in the server registers this yet. The default queue needs all other system components first.

## Checks

None yet.
