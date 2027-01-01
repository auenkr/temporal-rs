# History core: explicit version overrides on child start

Initial inventory at base 52050a59d6000f02494306739e541dd0c78eb695, Go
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
initiation event. At 52ec34e14 pinned and one-time targets stayed guarded; this does not
implement implicit inheritance, target membership or versioned worker routing.

The history-direct-reapply workflow with child_swap and child_auto enabled
checks initiation and start events plus the child's persisted override before
and after sequential History replacement. Two parent resets, retained and
deleted original parents, and duplicate completion checks exercise the
pending linkage. Replacement happens after child start, not between command
commit and initial transfer. The synthetic worker is not a deployed fleet.

## Pinned and one-time follow-up

[Targeted Actions](https://github.com/auenkr/temporal-rs/actions/runs/53149473275)
passed at 21270b8fdca0a1900b68e4d333e80e38f303d6cd. Both Go→Rust and
Rust→Go preserved pinned overrides (retained parent) and one-time overrides
(deleted original parent) through two parent resets and a sequential
History restart. Each case verified child linkage before and after, duplicate
completion rejection and unchanged durable parent state. The first matching
worker completion cleared one-time but retained pinned in the child row.

At command validation a missing target fails the workflow task with
BAD_START_CHILD_EXECUTION_ATTRIBUTES. A well-formed override targeting an
activity-only queue instead produces a durable child-start failure with
INVALID_VERSIONING_OVERRIDE and no child. Check the destination namespace
and workflow queue, not the parent's queue. Only classify the corresponding
Matching precondition; propagate unrelated errors. Reactivation stays behind
the existing dynamic flag and follows successful persistence.

Separate pinned Continue-As-New probes on each owner preserved inherited
version and override for a member queue and dropped both for an activity-only
queue. A successor may have only its start event during positive first-task
backoff. The [auto-upgrade job](https://github.com/auenkr/temporal-rs/actions/runs/53148798241/job/164583032696)
passed on e6b7e55f2e196f48d2318161588deb64fe8d58c3; that run's targeted job
failed on the original two-event assumption. The subsequent change was
fixture/workflow only. Dispatch history-direct-reapply with child_swap and
child_versions; add child_auto to include the separate regression job.

Scope: isolated synthetic Matching queue data, not deployment management.
No proof of implicit parent inheritance, cross-namespace handoff, eviction
between initiation and transfer, or reactivation delivery. Nexus command
dispatch and the other guarded transitions in the inventory remain separate.
