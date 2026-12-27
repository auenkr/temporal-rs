# Workflow heartbeat capability: isolate ordinary task starts

Source follow-up to 81e9c137, independently based on 027c447c. No cancellation
patch, new dispatch or runtime claim. Go pin 6f1263af and evals use the same
API revision 870a9983c75f. The Rust vendored PollWorkflowTaskQueueRequest
has control queue field 9 and optional capabilities field 12, with support
bit 1. No schema change is needed.

- Go Matching `matching_engine.go:1126` retains both poll inputs. History
  `api/recordworkflowtaskstarted/api.go:217` initializes the queue to empty,
  setting it only if the capability is true. Missing and explicit false both
  clear a previous value. The pinned Go suite in
  `service/history/workflow_heartbeat_notification_worker_control_queue_test.go`
  checks a timeout retry on a different worker (attempt 2), not just a new run.
- Rust History `engine/tasks.rs:171` unconditionally copies the poll queue;
  `workflow/mutable_state/workflow_task.rs:637` assigns it to the task and
  line 284 copies it to WorkflowExecutionInfo. Gate at normal start, not in
  serialization or the shared setter. This is independent of rollout and
  system.enableCancelActivityWorkerCommand. Never gate activity polls here.
- Inline successors are different: Go `api/respondworkflowtaskcompleted/api.go`
  lines 701 and 833 carry the existing task queue for notifications, as does
  Rust `engine/workflow_task_completion.rs:367`. Do not replace it with the
  completion request's worker control queue. Go eager starts check a separate
  capability in `api/create_workflow_util.go:121`; Rust `engine/start.rs:177`
  declines optional eager execution. A fallback poll is not eager evidence.

Next focused Actions probe: keep rollout zero and use pinned Go peers. Poll
a normal task with queue A and support true, verify the execution row, then
let the task time out and poll attempt 2 on B. Compare B with support true
versus empty with absent/false capability. Also check a capable empty queue.
Inspect decoded executions.data before completion, confirm attempt and request
identity, replay the same RecordWorkflowTaskStarted request and require no
version or queue change. Test inline inheritance separately using a different
completion queue. None of these cases proves notification dispatch; the
rollout 0/100 signal and Matching trace probe in 81e9c137 is a separate gate.

## Focused ordinary and inline pair

The follow-up on `t3/history-heartbeat-capability` gates only the ordinary
start assignment in engine/tasks.rs. `history_heartbeat_capability` uses
pinned Go peers and an ordinary raw poll, then checks executions.data for
absent, explicit false, true and capable-empty cases. Replay the same start
directly on 7234 with a different capable queue; require unchanged SQL record
version and execution info. Force an inline successor with a third queue on
completion. Its stored queue must inherit the original gated value, and its
token must close the same run with exactly eight linked events. No activity
or cancellation fixture, eager start, timeout retry or notification delivery
is involved. Coordinator confirmed Actions 52069212306 passed the paired
fixture on `t3/history-heartbeat-capability` (57a01519). The production-only
pick sent to M2 is af857e64b6e69a12a3d13f2355f1ce4e4c5ca3fd, the same
engine/tasks.rs change extracted on 275cf594, not a separate test run.
