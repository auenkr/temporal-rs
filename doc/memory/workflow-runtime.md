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

## Updates (`update.rs`)

- `Context::set_update_handler` has to be awaited: updates that came before the handler run inside of it.
  Updates of a name that has no handler once the workflow waits are rejected.
- Accepting and completing an update sends a message and a `ProtocolMessage` command, which takes a place
  in the history like any other command. A rejection is a message only.
- A replay takes the request from the `UpdateAccepted` event, or from `UpdateAdmitted` if the server had
  written that before. It does not validate the update again.
- The commands of a handler carry the ID of the update (`event_group_markers`). They get it from the
  `Context` that the handler receives, so do not use the context of the workflow in there.
- `Context::wait_until` is `workflow.Await`, `Lock` is `workflow.Mutex`, `all_handlers_finished` is
  `workflow.AllHandlersFinished`.

## Worker (`worker.rs`)

- The server hands out eager activities only if the worker asks for them in the completion. Those it
  hands out must be run; otherwise they wait for their timeout.
- `WorkerConfig::client_name` and `client_version` are the headers that the frontend checks. Workers in the
  server use `temporal-server`, like Go's. The SDK name in histories stays `temporal-go`.
- The limit of activities per second applies to polled tasks, not to eager ones. 0 in Go's options means
  100000.
- `Registry::run_activities_as` sets the caller of the requests that activities make.
  `tokio::spawn` loses the caller: use `headers::scope::spawn` or `scope::background`.
- The failure of an error has the type of the outermost Go error, without its package: `fmt.Errorf` with
  `%w` gives `wrapError`, and `errors.New` gives an empty type. `temporal_worker::service_error` does this
  for errors of the server.
- `ActivityContext` can be built by hand in tests, see `batcher/tests.rs`.

## Not there

- Nexus operations. A history with their events is refused, not ignored.
- Activities per second for a whole task queue.
- Completions over 4 MB in pages, poller groups, worker heartbeats and the worker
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
- The migration local activity requires a `MigrationTarget`. The namespace worker uses the History
  client's scheduler service and retains the workflow when the target is unavailable. The
  `chasm-migration` takeover case uses an isolated queue and a Go History owner.

## Worker handoff and workflow updates

Actions run [51571184327](https://github.com/auenkr/temporal-rs/actions/runs/51571184327)
passed TestWorkerServiceSchedule on 923e7600. It creates a schedule through the public API
with CHASM scheduler creation disabled and switches the worker service from Rust to Go,
back to Rust, then restarts Rust. This covers the workflow scheduler only.

Env::send already sends values on workflow channels. Keep the helper that emits update
protocol messages separate, since Rust does not overload inherent methods by argument type.
