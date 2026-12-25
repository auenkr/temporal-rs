# DLQ workflow of the system Worker (M7 rolling handoff)

Branch `t3/claude-m7-worker-dlq-workflows`, based on a80f8b3e. CI does not start by itself there: use
`gh workflow run lock.yml --ref <branch>` (formats, commits, starts CI) and `worker-compat.yml`.

## Status

- The workflow and its activities are ported and compared live with Go. Nothing is left to do in them.
- Next, in the areas of other workers: the server parts listed under "Missing in the Rust server".
  After that, let the comparison also run with Rust History and Frontend, and start the workflow
  through `MergeDLQTasks` instead of directly.

## Files

- `src/dlq.rs`: workflow `temporal-sys-dlq-workflow`, query `dlq-job-progress-query`, options.
- `src/dlq/activities.rs`: `dlq-delete-tasks-activity`, `dlq-read-tasks-activity`,
  `dlq-re-enqueue-tasks-activity`.
- `src/dlq/json.rs`: tasks in the form that `encoding/json` gives to a slice of messages.
- `examples/dlq.rs`: isolated worker and replayer. It refuses system namespaces.
- `evals/worker/testdata/dlq_test.go`: `TestDLQTakeover`, run by `worker-compat.yml`. An all-Go cluster,
  a recorder between the workers and the cluster that injects errors and holds calls back, and queues
  with their own source cluster name, seeded through Go persistence. Each case runs on Go and on Rust,
  and calls, events, failures, progress and what is left in the queue have to be the same.
- `evals/worker/testdata/dlq.go`: overlaid into the Go package to reach its component.

## Registration (for M3)

- `dlq::register_workflow` and `dlq::register_activities` on the default system worker queue, caller
  type background high.
- `dlq::register_activities` alone on a second worker for `temporal-sys-dlq-activity-tq`, with
  `run_activities_as(dlq::activity_caller())` (preemptable).
- `Dlq::history` is the routed history client, `Dlq::admin` is `clients.admin(cluster)`.
- Nothing in the server registers this yet. The default queue needs all other system components first.

## Missing in the Rust server

Found by reading the code. Without these the workflow only works next to Go services:

- History has no `GetDLQTasks`, `DeleteDLQTasks` and `AddTasks`.
- Frontend has no `PurgeDLQTasks`, `MergeDLQTasks`, `DescribeDLQJob` and `CancelDLQJob` (which
  terminates the workflow in Go).
- There is no global system worker, only per-namespace components.

## Learnings

- Parameters are `json/plain`, the page token is `binary/plain` even when empty, and the tasks for the
  enqueue activity are `json/plain` in the form of `encoding/json`, not of protojson.
- Activities do not heartbeat, so a canceled workflow closes at once while a call goes on.
- A batch that failed halfway is enqueued again as a whole, so tasks can reach history twice, as in Go.
- Go enqueues the shards of a batch in the random order of a map, Rust in the order of their numbers.
  Compare calls sorted, and inject errors into `AddTasks` only when a batch has one shard.

## Checks

- Worker compatibility run 51707557790 (9ce2b186): passed, with all 14 comparisons and both takeovers
  of `TestDLQTakeover`, and the older schedule, deployment, batch and CLI comparisons.
- CI run 51706478155 (7c911ad9): build, lints and unit tests passed, general evals still running.
  Since then only the eval, `worker-compat.yml` and this file changed.
- An earlier run failed in `merge-retries`, because the test had not allowed for the random order above.
