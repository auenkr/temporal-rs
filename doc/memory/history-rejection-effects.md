# History rejection details and persistence

M6 confirmed no additional rejection probes beyond the frozen windows.
`historyConn` recorded code and message, not `google.rpc.Status.details`.
`checkRemoteMethods` checked nil replies and persisted mutable state after
three calls together. `directSystemNexus` discarded cancellation replies and
checked a later successful start, not an immediate before/after snapshot.

`history_rejection_effects` isolates the six existing negative requests on
each History implementation, with Go peers and the Nexus direct config.
Require a nil response and full status proto equality to Unknown with exact
message and no details. After each rejection compare the control workflow's
database mutable state and namespace execution, current execution, CHASM node
and run-linked history node rows including PostgreSQL xmin. The synthetic
cancel token has no live target. This does not rule out transient effects,
queue writes, external calls or changes outside those rows. No success credit.

## What unchanged means

The request leaves `skip_force_reload` false. Go clears the lease context and
loads persistence (`go/service/history/api/describemutablestate/api.go`);
Rust clears and reloads the lease (`rust/crates/temporal-history/src/engine/describe.rs`).
The comparison uses `DatabaseMutableState`, not the cache or storage usage.
It compares each owner to its own pre-call control, not Go bytes to Rust
bytes. For that run the returned proto includes execution state and info,
next event ID, activity/timer/child/cancel/signal maps, requested signal IDs,
CHASM nodes, buffered events and checksum. This is logical equality, not
physical row identity for each auxiliary map.

SQL additionally compares contents and `xmin` of the selected rows to detect
committed rewrites even with equal values. It includes new execution roots
in the namespace (including the missing workflow ID) but selects history
nodes only by tree IDs matching current execution-table run IDs. It does not
scan orphan trees, `history_tree` metadata, visibility or task tables, or
observe writes later rolled back. The checks are snapshots, not a write log.

## Paired result

Actions `52189582698`, job `161385878925`, artifact `18008906038`, passed
`history_rejection_effects` at `2362c0f5e5a40cf913eba20fd3ec20fe9935162a`
on pinned Go and Rust History with Go peers. Each owner passed all six
per-request gates: missing service, missing operation and synchronous cancel
for `CancelNexusOperation`; `Complete` with malformed input, empty method
and `missing.method` on an absent workflow for `InvokeStateMachineMethod`.
All returned nil replies and exact Unknown statuses with zero details. After
each call the reloaded control state and selected SQL snapshot were unchanged.
This strengthens negative coverage only; neither RPC gains success credit.

## Queue and visibility follow-up

The original run did not observe asynchronous writes. The isolated follow-up
installs PostgreSQL AFTER triggers before starting the unpolled control.
Count committed inserts and updates whose task payload contains the workflow
UUID or namespace UUID in transfer, timer, visibility, replication, generic
immediate/scheduled History and Matching tasks/tasks_v2 tables. Record
inserts, updates and deletes for the namespace in executions_visibility.
Require transfer, visibility and Matching task writes, a visibility mutation
and the visible control row before accepting two equal baseline samples.
Check the cumulative counts after each original rejection and again two
seconds after the last, retaining the original status and persistence gates.

This observes a quiet isolated namespace, not a request ID in each task.
The system cancel has no workflow ID. Concurrent work could cause a false
positive; investigate any change before attributing it to an RPC. Task
deletes are normal queue draining and excluded. Encodings without either
literal UUID, DLQs, in-memory dispatch, external calls, rolled-back writes
and work after the observation window are not covered. The two databases
are sampled sequentially.

Actions `52192181418` at `a9da2a63c00a815e62daf76648bb8548919abf35`
passed job `161394263148`, artifact `18008469515`. Both Go and Rust History
passed the seed controls and all six original rejection gates. Neither owner
showed additional matching task writes or namespace visibility mutations
at any per-call sample or at the final two-second check. This is bounded
negative evidence, not proof of global inactivity or a successful RPC.
