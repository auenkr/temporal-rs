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
