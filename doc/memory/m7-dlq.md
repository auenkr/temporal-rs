# History DLQ: system Worker, History and Frontend (M7 rolling handoff)

Two branches. CI does not start by itself on either: use `gh workflow run lock.yml --ref <branch>`
(formats; starts CI only if it had something to commit, else run `ci.yml` too) and `worker-compat.yml`.

- `t3/claude-m7-worker-dlq-workflows`, frozen at fba0ed64: workflow and activities. Done.
- `t3/claude-m7-dlq-services`, on top of it and of main: the calls of History and Frontend.

## Status

- Workflow, activities: ported and compared live with Go.
- History `GetDLQTasks`, `DeleteDLQTasks`, `ListQueues`, `AddTasks`: written and compared live with Go.
- Frontend `PurgeDLQTasks`, `MergeDLQTasks`, `DescribeDLQJob`, `CancelDLQJob`: written and compared live with Go,
  on History in Go and in Rust.
- Not here: the global registration of the workflow and its activities in the Rust server, which is M3's.
  Until then these jobs need a Go system Worker.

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

- `temporal-history/src/handler/dlq.rs`, `src/shard/tests/dlq.rs`: the calls of History.
- `temporal-frontend/src/admin_handler/dlq.rs`, `tests/dlq.rs`: the jobs. They call this cluster's own
  WorkflowService, as Go does through its system SDK client.
- `evals/worker/testdata/dlq_history_test.go`: `TestDLQHistory`, one script against History in Go and Rust,
  and a queue that passes Go, Rust, Go with its page token.
- `evals/worker/testdata/dlq_jobs_test.go`: `TestDLQJobs`, one script against Frontend in Go and Rust. Each
  side then describes the jobs of the other. `DLQ_HISTORY` picks the History behind it and behind
  `TestDLQTakeover`.

## Registration (for M3)

- `dlq::register_workflow` and `dlq::register_activities` on the default system worker queue, caller
  type background high.
- `dlq::register_activities` alone on a second worker for `temporal-sys-dlq-activity-tq`, with
  `run_activities_as(dlq::activity_caller())` (preemptable).
- `Dlq::history` is the routed history client, `Dlq::admin` is `clients.admin(cluster)`.
- Nothing in the server registers this yet. The default queue needs all other system components first.

## Known differences from Go

- Go panics without a `DlqKey`, without `InclusiveMaxTaskMetadata` in a purge or merge, and when it
  deletes from a queue that never had a message. Rust answers InvalidArgument, and 0 deleted.
- `AddTasks` of History: errors of the write have the details of a service error in Rust.
- `GetDLQTasks` fails in Rust on a blob with an unknown encoding, which Go returns as it is.
- The identity of the jobs is `temporal-system`, not `pid@host@`.

## Learnings

- Parameters are `json/plain`, the page token is `binary/plain` even when empty, and the tasks for the
  enqueue activity are `json/plain` in the form of `encoding/json`, not of protojson.
- Activities do not heartbeat, so a canceled workflow closes at once while a call goes on.
- A batch that failed halfway is enqueued again as a whole, so tasks can reach history twice, as in Go.
- A merge sends the tasks to the *source* cluster of the queue. Tests that need their own queue and a
  working merge vary the target cluster instead.
- The ID of a job names its queue. Starting another job on it returns the token of the one that runs,
  without an error, whatever that one does.
- `ServiceErrorInterceptor` in Go turns codec errors into `DataLoss` at the edge of every service. Rust does
  it in `From<PersistenceError> for ServiceError`. An unknown encoding stays `Unknown`. The history queues
  must see the original error, whose type sends the task to the DLQ at once (`queues/error.rs`).
- History refuses tasks of a workflow on another shard, so seed queues with the shard of the workflow ID.
- The Go SDK sends zero timeouts and an empty header, and the started event keeps them.
- `queue_messages` keeps the last message for its ID, so IDs are not used twice after a queue was emptied.
- Go enqueues the shards of a batch in the random order of a map, Rust in the order of their numbers.
  Compare calls sorted, and inject errors into `AddTasks` only when a batch has one shard.

- `TestDLQTakeover/cancel` found that Rust History refused to cancel a running activity whose worker has a
  control queue, which every worker with the Go SDK 1.51 has: `Error::NotPorted`, and the workflow task
  timed out until the activity ended. `engine/commands.rs` now collects the commands and adds them after
  the last command and message, like Go. `TestDLQTakeover/cancel-command` checks that they arrive.

## Checks

- Worker compatibility run 51720972166 (d26533de): passed. `TestDLQHistory`; `TestDLQTakeover` and
  `TestDLQJobs`, each with History in Go and in Rust; and the older schedule, drainage, batch and CLI
  comparisons.
- CI run 51721144281 (d26533de): clippy, build and all unit tests passed. The general evals were still
  running when this was written.

Before History and Frontend, on `t3/claude-m7-worker-dlq-workflows`:

- Worker compatibility run 51707557790 (9ce2b186): passed, with all 14 comparisons and both takeovers
  of `TestDLQTakeover`, and the older schedule, deployment, batch and CLI comparisons.
- CI run 51706478155 (7c911ad9): passed, including the general evals.
  Since then only the eval, `worker-compat.yml` and this file changed.
- An earlier run failed in `merge-retries`, because the test had not allowed for the random order above.
