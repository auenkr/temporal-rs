# Go-compatible workflow runtime (`rust/crates/temporal-workflow`)

System workflows of the Go server (scheduler, worker deployments, batcher, delete namespace ...) run on
the Go SDK. A run can outlive the worker, so a Rust worker has to continue Go's histories and the other
way round. Temporal's SDK Core cannot do that: it uses other names and metadata for local activity,
side effect and version markers. This crate therefore talks to the workflow task API directly and
follows Go SDK 1.51.0 (`internal/internal_event_handlers.go`, `internal_command_state_machine.go`,
`internal_task_handlers.go`). It names itself `temporal-go`/`1.51.0`, because the server and the SDK
choose behaviour by that name and version.

## Rules for workflow code

- Wait only on futures of the crate (`Future::get`, `ReceiveChannel::receive`, `Selector::select`,
  `Context::sleep`). Coroutines run in the order in which Go would run them; Tokio futures would not.
- A `panic!` fails the workflow task, as in Go. It does not fail the workflow.
- The order of commands matters, not only their number. Loops over maps must have a fixed order, or
  must not make commands.
- Values are written with `value::message` (binary protobuf) or `value::json`, like the server's
  `sdk.PreferProtoDataConverter`. `Payload` JSON written for `any` loses the `type` metadata.
- The state that queries read must be stored while the workflow waits. The scheduler does this in
  `Scheduler::wait`.

## Not there

- Workflow updates and Nexus operations. A history with their events is refused, not ignored.
- Completions over 4 MB in pages, eager activities, poller groups, worker heartbeats and the worker
  control queue, activity rate metadata, deadlock detection.
- The queries `__stack_trace`, `__open_sessions` and `__temporal_workflow_metadata` say that this worker
  does not support them.

## Scheduler (`temporal-worker/src/scheduler`)

- `workflow.rs` is `workflow.go` with all versions (0 to 14). A version check that looks useless keeps an
  old history replayable: do not remove one.
- `tests/scheduler_replay.rs` replays the 19 histories of `go/service/worker/scheduler/testdata`. They hold
  the old enum names (`WorkflowExecutionStarted`, `Normal`), which the test converts; nothing else in
  them is changed.
- `evals/worker/testdata/takeover_test.go` moves a running schedule between Go and Rust workers, also with
  a killed worker, retried local activities and continue-as-new, and replays each run on both sides.
- `temporal_worker::scheduler::list_info` is Go's `GetListInfoFromStartArgs`, for the frontend.
- The migration to CHASM needs a `MigrationTarget`. Without one it fails, and the schedule stays in the
  workflow.
