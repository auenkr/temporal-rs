# History core: explicit auto-upgrade on child start

Base 52050a59d6000f02494306739e541dd0c78eb695, Go
6f1263af4e13f70502187053004d4680d582e043. This is a source inventory,
not a fresh service-wide parity run. Replication and scheduler are excluded.

* RPC surface: no missing HistoryService override identified. The 79-method
  audit in history-rpc-inventory.md covered this Go pin; the handler.rs
  delta since that audit does not remove any RPC implementations. Presence
  does not imply support for all requests. UpdateWorkflowExecutionOptions
  still guards time skipping and Matching version checks; mutable-state
  rebuild rejects CHASM children and buffered events. Task refresh rejects
  CHASM executions. See engine/workflow_options.rs, reset/repair.rs and verify.rs.
* Workflow task dispatch: engine/commands.rs handles 15 command types.
  ScheduleNexusOperation and RequestCancelNexusOperation fall through to
  NotPorted. These require more than dispatch: durable operation state,
  cancellation, completion and replay must agree. Unspecified is invalid.
* Transition gaps: engine/continuation.rs rejects continuations requiring
  cross-queue version checks. The child path rejected every explicit
  versioning override even though history_builder/factory.rs already emits
  normalized overrides. Unlike pinned targets, explicit auto-upgrade needs
  no deployment membership lookup. This makes it a bounded production fix.

Pinned Go validates override structure in workflow_task_completed_handler.go
and gives explicit overrides precedence in transfer_queue_active_task_executor.go.
Rust now validates the command after ordinary attribute checks, accepts
normalized auto-upgrade, and builds the child request from the durable
initiation event. Pinned and one-time targets stay guarded; this does not
implement implicit inheritance, target membership or versioned worker routing.

The history-direct-reapply workflow with child_swap and child_auto enabled
checks initiation and start events plus the child's persisted override before
and after sequential History replacement. Two parent resets, retained and
deleted original parents, and duplicate completion checks exercise the
pending linkage. Replacement happens after child start, not between command
commit and initial transfer. The synthetic worker is not a deployed fleet.
