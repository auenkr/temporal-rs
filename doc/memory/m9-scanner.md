# Scanner of the system worker (M9)

Port of `go/service/worker/scanner`. Branch `t3/claude-m9-system-scanner`.

## Status

| Part of the Go scanner | Rust |
|---|---|
| Task queues (`temporal-sys-tq-scanner`), only with an SQL store | done, see "Evidence" |
| History, executions (not for SQL), build IDs, schedule invariants | missing |
| Start by the worker service | missing, see "Registration" |

## Files

- `rust/crates/temporal-worker/src/scanner.rs`: workflow, start request with retries, worker limits
- `rust/crates/temporal-worker/src/scanner/taskqueue.rs`: the activity
- `rust/crates/temporal-worker/examples/scanner.rs`: worker, `--start`, `--replay` for the eval. It only accepts
  namespaces that start with `evals-`. The start goes through the client of the official SDK.
- `evals/worker/testdata/scanner{,_taskqueue,_test}.go`, `evals/config/scanner.yaml`, `.github/workflows/scanner.yml`

## What a scan does (from the Go source)

- It lists all queues of the classic tables in pages of 32, not those for fairness, and works on 32 at a time.
- It reads batches of 16 tasks of the main subqueue. One task in a batch that has not expired keeps the whole batch.
  A task without an expiry time never expires.
- After 256 tasks a queue waits until the others had their turn.
- A queue without tasks is deleted if its metadata is 48 hours old, it has no `exclusive_worker_assignment`, and its
  name does not start with `temporal-sys-tl-scanner`. The delete has the range ID from the list as its condition, so a
  queue that matching took over since then stays.
- Go does not look at the other subqueues: tasks there stay in the table when their queue is deleted. Rust does the same.
- List, read and task deletes are repeated for ever. The delete of a queue is only repeated for `ResourceExhausted`;
  otherwise the next scan does it.

## Differences from Go

- The activity ends as soon as the scan does. Go looks every 10 seconds, and for the rest of the queues every minute.
- When cancelled, Go's driver cancels the statement in the database. In Rust the call is dropped, and the database may
  still finish a statement that it has begun. That is safe: every delete is right by itself, whoever waits for it.
- Rust hears of a cancellation with a heartbeat, up to a minute later. Go heard of it within a second, probably through
  the worker control queue, which `temporal-workflow` does not support (see `workflow-runtime.md`).

## Registration (for M3)

- Own queue `temporal-sys-tq-scanner-taskqueue-0` in `temporal-system`; never on a shared queue. Go registers the
  history and executions scanners on this queue too, but starts only the task queue scanner there.
- Conditions: the default store is SQL, and `scanner::is_enabled` (`worker.taskQueueScannerEnabled`).
- `register_workflow`, `register_activities` with the classic `TaskManager`,
  `run_activities_as(scanner::activity_caller())`, `scanner::worker_config` with identity `temporal-system@<host>`.
- Run `scanner::start_with_retry` in the background with the frontend; the token ends it when the server stops.
- Until then nothing in the server uses this module.

## Evidence

[Scanner run](https://github.com/auenkr/temporal-rs/actions/runs/51727812702) and
[CI](https://github.com/auenkr/temporal-rs/actions/runs/51727811435) on `8ac73cbd`, all jobs green:

- `scan`: Go and Rust each delete 648 tasks and 74 queues, and keep the same live tasks, range IDs and queues (in use,
  not expired, assigned, reserved name). 84 fixtures: three pages and two queues over 256 tasks. Same history.
- `start`: the same started event, and each side accepts the workflow that the other one started.
- `cancel`: same history. Go left 48 of 48 tasks and Rust 32, the one batch that the database had begun.
- `handoff-go-rust`, `handoff-rust-go`: a worker stops during a delete, the other side finishes with attempt 2.
- The histories of `scan`, `cancel` and both handoffs replay in Go and in Rust.
- 9 unit tests, also for a queue whose range ID changes after it was listed.

[Worker compatibility](https://github.com/auenkr/temporal-rs/actions/runs/51732970962) is green on `d48d2bea`, which has
the same Rust code. On `8ac73cbd` it failed with a query deadline in `TestScheduleTakeover/deployment-parent`, before the
retry of such queries on main was merged.

Not tested: a worker that is killed (the next attempt waits for the heartbeat timeout of 5 minutes), a run that the
cron schedule itself starts, MySQL, and the real server, because nothing registers the scanner yet.

## Learned

- A Go `config.SQL` made by hand needs `TaskScanPartitions: 1`. With 0, `ListTaskQueue` returns empty pages for ever.
- Go sends an empty `header` with the start request and with every activity. `temporal-workflow` now does so for all
  activities. Child workflows, signals and continue-as-new are not compared yet.
- Postgres has 100 connections. Pools of 40 per side made Rust wait 30 seconds for one.

## Next

Registration by M3, then history scanner, build ID scavenger, schedule invariants and executions scanner.

## Integration

M3 owns `global.rs` and `services/worker.rs`. When merging `worker/m3-global-registration`, keep its DLQ, parent-close
and `TestGlobalWorkerCLI` steps in `worker-compat.yml`; the scanner has its own workflow file.
