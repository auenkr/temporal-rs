# Classic History rebuild inventory

Reviewed against Go 6f1263af4. The initial inventory at Rust 83404b1c6
identified bounded time skipping as missing from administrative rebuild.

## Bounded local clock replay

Select `rebuild=true` in History time skipping. Each writer uses a separate
PostgreSQL database and the clock-enabled local namespace. Stop History,
replace it with the other implementation, rebuild twice, then swap back
and repeat. The harness checks distinct PIDs and executables. Go Frontend
and Matching stay fixed. The original history must remain identical, with
one database version increment per repair and unchanged branch and next ID.

* Only the fresh state allocated by administrative repair opts into local
  bounded replay. Replay shares clock mutation with the active writer
  without appending another transition. The final passive snapshot here
  is a local database overwrite. The normal passive guard stays in place.
* Go `service/history/workflow/mutable_state_rebuilder.go` calls
  `ApplyWorkflowExecutionTimeSkippingTransitionedEvent` in `timeskipping.go`.
  Reject absent time-skipping state or a missing target without the
  disable flag. Derive skipped duration from recorded event time and
  target. Go regenerates timer tasks on active transactions only.
* Keep passive transaction and state sync guards in `transaction.rs` and
  `state_sync.rs` until the corresponding comparisons establish that the
  standby never dispatches a timer. Unbounded and inherited clocks require
  separate evidence.

[Run 53160074479](https://github.com/auenkr/temporal-rs/actions/runs/53160074479)
passed at `8856423b20b3e8530e0ce4002b22b716d9c39422`. Both directions
matched for the reached 30-minute target, the 10-minute timer that fired
and closed first, and the 40-minute pending timer. The pending timer
produced one new UserTimer per full repair. The fired timer produced
only DeleteHistoryEvent. Go creates two WorkflowRunTimeout tasks on the
open runs through task refresh and expiration refresh. Compare the new
task multiset for each overwrite, not all historical queue rows.

Go recomputes an unpropagated fast-forward target from current time at
rebuild. Preserve recorded skipped duration independently of that target.
Use physical shard time for the administrative rebuild timestamp.

[Run 53161139246](https://github.com/auenkr/temporal-rs/actions/runs/53161139246)
at `019af1cbd4db1bab737c68d03ade06701fcb74d7` passed four Rust tests but
exposed an incorrect nanosecond assertion on the pending wake-up. Go
`service/history/shard/task_key_generator.go` adds one millisecond then
truncates to milliseconds for the persisted visibility time.

[Run 53162350386](https://github.com/auenkr/temporal-rs/actions/runs/53162350386)
passed at `90954f75f4b7daf86084625bd3d0803f1975bc33`. Four focused Rust
tests passed, including rejection without clock state or target, and a
disable-only event that neither appends history nor advances the clock.
Go → Rust → Go and Rust → Go → Rust each performed 16 repairs across four
workflows. Each pending fast-forward on the unpolled queue produced one
TimeskippingTimer carrying the exact clock transition stamp and rounded
deadline, with count zero and next event ID 3. No new user timer appeared
for the already fired timer. The fixture checks pending tasks at persistence
time and does not wait 30 minutes for the fast-forward wake-up.

Next compare inherited clock state on Continue-As-New, especially a target
already reached at successor start. Keep the propagated-start guard until
initial offset and count, ancestry, absolute target and successor task
deadlines have been checked. Active clock configuration changes during
replay and remote time-skipping recovery also remain outside this scope.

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
