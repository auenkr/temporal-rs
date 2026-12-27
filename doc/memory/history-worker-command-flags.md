# History worker commands: persisted cancellation versus direct heartbeat

Source inspection only at 027c447cf1b874b16bf434b15c4fb7c5cf9609bc and
pinned Go 6f1263af4e13f70502187053004d4680d582e043. Separate cancellation
candidate 584a70716fd1b17c9fc1f3c1d817330aa20e7d1e is queued, not a pass.
This note neither includes nor depends on that patch.

## Persisted cancellation

- `system.enableCancelActivityWorkerCommand` (namespace, default true): Go
  `service/history/workflow/task_generator.go:617` gates task creation;
  `mutable_state_impl.go:5197` also gates close. `common/workercommands/dispatcher.go:77`
  checks again at delivery. Rust `temporal-history/src/workflow/mutable_state/close.rs:324,386`
  already checks both generation paths but inherited the default until 584a7071
  wired the namespace setting. `temporal-server/src/services/history/worker_commands.rs:179`
  independently rechecks at dispatch. A quiet poller cannot prove zero inserts.
- No second generation gate found. `system.workerCommandsMaxAttempts` is global
  (30), not a generation switch. Go `outbound_queue_active_task_executor.go:110`
  and Rust `worker_commands.rs:174` drop when attempt **exceeds** the cap;
  both start at one (`queues/executable.go:267`, `queues/queued_task.rs:176`).
  Thus cap zero should still persist a task but suppress the first send.
  Go standby executor line 109 and Rust `history/queues.rs:271` drop these tasks.
- `system.workerCommandsDispatchTimeout` is global, 5s in normal builds (Go
  applies debug.TimeoutMultiplier). Go dispatcher line 92 sets a context
  timeout, Rust `worker_commands.rs:186` sets a request timeout. No runtime
  deadline/retry equivalence claimed. `frontend.WorkerCommandsEnabled` gates
  client-facing operations, not this History task generator.

## Concrete adjacent gap: workflow heartbeat notifications (WHN)

Go `service/history/api/recordworkflowtaskstarted/api.go:217` copies the poll
control queue only if `SupportsWorkflowHeartbeatNotification` is true. Rust
`temporal-history/src/engine/tasks.rs:171` copies it unconditionally and
`workflow/mutable_state/workflow_task.rs:284` stores it in execution info.
This difference is observable even with rollout zero. Do not apply this
workflow-task capability gate to activity polls. Go eager start separately
checks eager capabilities in `api/create_workflow_util.go:121`.

Go `service/history/workflow/context.go:1127` handles new buffered events
after a successful active write. `workflow_heartbeat_notification.go:107-157`
selects the first eligible buffered input on a started task, accounting for
pending updates. A signal qualifies; ActivityTaskStarted alone does not.
Lines 198-227 rebuild the current task token and skip an empty queue. Lines
231-291 send directly and asynchronously to Matching, not through category 7.
Rollout is namespace-scoped (default 0, stable namespace + NUL + workflow ID);
dispatch timeout is separately namespace-scoped (default 600ms). There is
also an update path in `api/updateworkflow/api.go:123`. Rust declares both
`WORKFLOW_HEARTBEAT_NOTIFICATION_*` settings in `temporal-dynamicconfig/src/keys.rs:2567`
but no History consumers or equivalent direct WHN dispatch were found. Raising
the cancellation retry cap cannot enable this path.

## Next disposable paired test (not dispatched)

Keep Go Frontend, Matching and Worker; vary only History. Use raw workflow
polls with a nonempty unique control queue, no activities, no updates and
an outstanding normal task. Cross capability absent/true with namespace
rollout 0/100; set cancellation false throughout. Before signaling, decode
`executions.data` and require an empty queue without capability, the supplied
queue with capability regardless of rollout. Start a ready control poller and
trace Matching DispatchNexusTask calls for that queue. Buffer two distinct
signals while holding the same task. Expect one direct WHN only for capable
100%, matching execution and current task token; no retry for signal two.
Use dispatch traces plus bounded waits rather than inferring absence from a
poll timeout. Require zero persisted WorkerCommands tasks in every cell and
both signals exactly once after task completion. Keep eager starts and Update
admission separate. For a cancellation-only dispatch control later, reuse the
584a7071 capture with cancellation enabled and caps 0/1: one committed task
in both, zero/one sends to a ready successful worker, respectively.
