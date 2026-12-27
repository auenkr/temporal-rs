# ScheduleWorkflowTask direct parity

Existing refresh work invokes VerifyFirstWorkflowTaskScheduled, not the
scheduling RPC. Pinned Go `service/history/api/scheduleworkflowtask/api.go`
only suppresses an explicit first-task request when the run had or has a
task. All other calls load the start event and use AddFirstWorkflowTaskScheduled.
The previous Rust non-first shortcut discarded parent clock and backoff and
silently accepted an already pending task. The shared state machine already
returns the Go Internal error for that invalid transition.

The paired scenario supplies synthetic parent/root identifiers to start a
child without an automatic task. It checks missing namespace/execution/run,
closed execution, schedule 2, first-task retries while pending and idle,
and non-first schedule 5 with a changed parent clock. A fresh Go owner must
preserve the SQL record on retry and complete task 5 with correct event
links. This does not simulate parent transfer processing or delayed starts.

Actions: History remove signal mutable state, artifact `history-schedule-task`.
Coordinator confirmed 52064921525 passed at 0fee4f2a, stacked on 76a392e8, not CHASM mode.
