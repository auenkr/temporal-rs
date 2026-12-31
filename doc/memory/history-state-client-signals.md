# History snapshot recovery for client and workflow signals

Go pin `6f1263af4e13f70502187053004d4680d582e043` deduplicates the
request ID before appending a signal (`go/service/history/api/signalworkflow/api.go:46`),
records it in mutable state and passes it to the event factory (`:98`).
`go/service/history/historybuilder/event_factory.go:833` carries the name,
payload, identity, header, external sender and request ID in history.

For a missing run, `go/service/history/ndc/workflow_state_replicator.go:1846`
uses `NewSanitizedMutableState`, which loads the request set from the
source row. This differs from an incremental state merge. With transition
history disabled both signal request transition markers are absent, and
`applySignalRequestedIds` (`workflow/mutable_state_impl.go:10239`) skips
equal markers. Rust's event replay increments the count but does not
itself populate this set. Seed the validated request IDs on the newly
rebuilt run, without changing ordinary snapshot or mutation merge rules.

Run `history-state-backfill.yml` with `cancellation=signal`. Each receiver
gets completed and failed roots in three client layouts and a mixed layout:

- Before polling, signal 3 intervenes between schedule 2 and start 4.
  Completion 5 still references schedule 2, and the run closes at 6.
- While task 3 is held, completion 4 flushes signal 5 and schedule 6
  together. Task 7 completes at 8 and the run closes at 9.
- Across three tasks, pairs arrive before each poll (3–4, 10–11,
  17–18) and flush after each nonfinal task completion (7–8, 14–15).
  Starts and completions must still reference schedules 2, 9 and 16.
  The run closes at 21. Replay the first request across task boundaries
  in addition to repeating each new request immediately.

Go `historybuilder/event_store.go:532` preserves relative signal order
when reordering buffered events. Check distinct payloads and descending
request IDs in event order, but sort copies of the persisted ID sets:
their iteration order is not a history ordering guarantee. Reject repeated
nonempty IDs in history and require exact client ID and event-count agreement.

Each client request is sent twice. Compare the complete source and target
history, count, request set, empty buffer, current owner and physical
history rows after both initial delivery and replay. One successful
remote read is allowed per run. This path excludes unflushed buffers,
child runs, forks, pending outgoing workflow transfers,
retry policies, cron and non-root CHASM nodes.

[Focused run 52857694476](https://github.com/auenkr/temporal-rs/actions/runs/52857694476)
on `2d06cd1bc` passed 24 Rust tests and both Go→Go and Go→Rust jobs.
Each receiver verified four signaled runs: success and failure at event
6 and at event 9. Duplicate client calls produced one signal; duplicate
snapshot deliveries retained the request ID and did not refetch history.

[Focused run 52859318564](https://github.com/auenkr/temporal-rs/actions/runs/52859318564)
on `c86ebbabc` passed 24 Rust tests and all six histories per receiver
(Go→Go and Go→Rust). Both 21-event outcomes retained ten ordered signals
and ten distinct request IDs despite immediate and delayed duplicates.
Snapshot replay preserved durable history and ownership without refetch.

## Workflow transfer cleanup

Pinned Go generates a UUID for the transfer in
`go/service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1444`.
`go/service/history/transfer_queue_active_task_executor.go:1917` sends it
with `history-service` identity and the sending workflow and run IDs.
After recording the sender acknowledgment, `:879` removes the target's
request ID. This does not remove the event or decrement the signal count.
Only validated workflow-origin IDs may be absent from the snapshot set.
Reject unknown or repeated IDs and seed only those still present.

The four-task fixture uses two separate sending workflows. Wait for each
sender's acknowledgment of initiation 5 and target-side cleanup. Signal 3
precedes polling; client signals 6 and 10 and workflow signal 14 flush on
task completion. Check each sender, identity, payload and header, then
compare the entire history on both deliveries. Expect four signals but
only two persisted client request IDs at close 18.

[Focused run 52860573698](https://github.com/auenkr/temporal-rs/actions/runs/52860573698)
on `7e8226e55` passed 24 Rust tests and eight histories per receiver.
Go→Go and Go→Rust both confirmed sender cleanup, completed and failed
18-event histories, and duplicate snapshot replay without refetch.
The fixture does not exercise a transfer still awaiting cleanup at close.

## Rust-originated snapshots

Dispatch `history-state-backfill.yml` with `cancellation=signal-rust`.
This reuses the `signal` case with `sender` (Rust→Go) and `sender-rust`
(Rust→Rust), leaving `cancellation=signal` for the Go source. The workflow
already uses all 25 dispatch inputs, so extend the choice, not the input count.

[Focused run 52861899874](https://github.com/auenkr/temporal-rs/actions/runs/52861899874)
on `807cda8e7` passed 24 Rust tests and both receiver jobs. Each verified
eight histories (completed and failed at 6, 9, 21 and 18 events), including
ordered client duplicates, workflow sender identity and transfer cleanup.
Duplicate delivery preserved ownership, persisted IDs and history without
another fetch. No Rust-source divergence was observed in these layouts.

## Continue-As-New client signals

Pinned Go `go/service/history/workflow/mutable_state_impl.go:666` builds
the successor with `NewMutableState`, which allocates a fresh pending
request set at `:372`. The previous run's signal IDs do not follow it.
Use `cancellation=signal-tail` for the Go-source chain comparison. Each
run receives the same workflow-wide request ID and a private run ID,
each sent twice with run-specific payloads. Expect exactly two signals
in that order, and only those two IDs in each run's stored set.

[Run 52863320604](https://github.com/auenkr/temporal-rs/actions/runs/52863320604)
showed why fixed signal positions are incorrect. Go `signalworkflow/api.go:84`
does not create a task during first-task backoff. The two signals and
one schedule occupy events 2–4. Keep waiting for the schedule when a
signal arrives during backoff. Start 5 and completion 6 must reference
the actual schedule, and completion 6 must reference start 5.

The fixture covers both two-run orders and every three-run order. Linked
runs must not become current; the completed tail remains current through
duplicate and stale predecessor delivery. Check the complete history,
branch, attempt, links and request set after replay. The Rust path keeps
the workflow-initiated ancestry checks and excludes retry policies, cron,
children, forks and unflushed buffers.

[Focused run 52864260974](https://github.com/auenkr/temporal-rs/actions/runs/52864260974)
on `350630fab` passed 24 Rust tests and all eight delivery orders on both
Go→Go and Go→Rust. Each receiver verified 22 runs: eight roots scheduled
at event 2 and fourteen successors scheduled at event 4. Each run retained
its own two request IDs; stale predecessors never displaced the tail.

## Mixed senders across Continue-As-New

Dispatch `cancellation=signal-chain` for the four Go/Rust History pairings.
Every run receives a repeated shared client ID, a signal from a distinct
sending workflow, then a repeated run-specific client ID. Wait for the
sender's acknowledgment and target cleanup before the second client ID.
Check the sender workflow and run IDs, identity, input and header, ignoring
only the position of the first task schedule relative to the signals.
Start 6 and completion 7 must agree on that schedule. At close 8 each run
has three signal events and exactly two persisted client request IDs.

The receiver validates the workflow sender and transfer UUID before
allowing the ID to be absent. No pending transfer is inferred from history.

[Focused run 52865993655](https://github.com/auenkr/temporal-rs/actions/runs/52865993655)
on `c444affe5` passed 24 Rust tests and Go→Go, Go→Rust, Rust→Go and
Rust→Rust. Each pairing confirmed 22 transfer cleanups and all eight
delivery orders, including duplicate and stale replay. Schedules appeared
at 2, 4 or 5 across fixtures. Compare each receiver to its own source:
task backoff and asynchronous sender acknowledgment can change the
schedule position without changing signal order or ownership.

## Incoming transfer ID retained at close

Go `transfer_queue_active_task_executor.go:879` requests cleanup only
after delivery and sender acknowledgment. `api/removesignalmutablestate/api.go`
checks that the target is running before deleting its ID. If close wins,
cleanup returns NotFound. `api/signalworkflow/api.go:46` checks the request
set *before* checking running state, so a duplicate still succeeds but a
fresh ID fails. These are target-side deduplication records, not outgoing
work to resume. See [outgoing signals](history-state-outgoing-signals.md)
for the separate six-event closed sender recovery path.

Use `cancellation=signal-pending` to exercise the target RPC sequence
deterministically. Start a sender workflow and call History directly with
its identity and a transfer UUID twice, then close the target before the
cleanup RPC. This models the receiver boundary; it does not interrupt or
reconstruct a sender queue task. Retry the same ID and a fresh ID after
close. Read `DatabaseMutableState` on both sides and require the exact
three IDs (two clients and the transfer) and three ordered events per run.
The history must contain a validated sender, matching request UUID and
unique signal IDs. Never seed an ID from history alone: a missing external
ID may already have been cleaned up.

[Focused run 52867452538](https://github.com/auenkr/temporal-rs/actions/runs/52867452538)
on `da0a9c68f` passed 24 Rust tests and all four Go/Rust pairings. Each
pairing confirmed 22 closed-run duplicate checks across eight orders.
Replay retained the run-specific IDs and durable history without another
fetch, and stale predecessors did not displace the current run.
