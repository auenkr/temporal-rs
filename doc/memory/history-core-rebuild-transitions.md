# Classic History rebuild inventory

Reviewed against Go 6f1263af4 and Rust 83404b1c6. This is source analysis.
The Nexus loss comparison does not exercise administrative rebuild.

## Next production gap

Prioritize replay of bounded workflow time skipping from a configured
start through a persisted fast-forward transition. A Go-created history
can fail at the first event in Rust even before it reaches the transition.
Start with a single workflow, one pending timer and a bounded target.
Compare rebuilding on either owner, then restart and confirm the same
workflow clock, session count, target reached flag, transition stamps and
one timer fire. Compare the final disable-only event separately.

* `workflow/mutable_state/rebuild.rs` rejects configured starts and
  WorkflowExecutionTimeSkippingTransitioned. OptionsUpdated delegates to
  `options.rs` and `time_skipping.rs`, where remote config is limited to
  inert state. Active transition code adds a new history event. Rebuild
  must apply an existing event without appending it again.
* Go `service/history/workflow/mutable_state_rebuilder.go` calls
  `ApplyWorkflowExecutionTimeSkippingTransitionedEvent` in `timeskipping.go`.
  Reject absent time-skipping state or a missing target without the
  disable flag. Derive skipped duration from recorded event time and
  target. Go regenerates timer tasks on active transactions only.
* Keep passive transaction and state sync guards in `transaction.rs` and
  `state_sync.rs` until the corresponding comparisons establish that the
  standby never dispatches a timer. Unbounded and inherited clocks require
  separate evidence.

## Other boundaries

* ActivityPropertiesModifiedExternally and WorkflowPropertiesModifiedExternally
  return Unimplemented in both rebuilders. Unknown events still require a
  recognized pending-item transition. Classic Nexus events, including failed
  cancellation, have a replay handler in Rust.
* `engine/reset/repair.rs` guards buffered events and component children.
  A history-only rebuild cannot infer unflushed state. Preserve this guard.
* `engine/replication.rs` guards partial batch overlap, missing predecessors,
  competing continuations and non-current forks, bundled reset successors,
  former-owner conflicts and failover redrive. Fork recovery rejects buffered
  or transition-tracked branches and non-discardable tails. These are separate
  ownership and reapplication problems. Do not broaden the replay event
  match to accept them.
