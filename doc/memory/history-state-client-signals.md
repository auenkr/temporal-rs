# History snapshot recovery for client signals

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
gets completed and failed roots in three layouts:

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
nonempty IDs in history and require exact set and event-count agreement.

Each request is sent twice. Compare the complete source and target
history, count, request set, empty buffer, current owner and physical
history rows after both initial delivery and replay. One successful
remote read is allowed per run. This path excludes workflow senders,
unflushed buffers, child runs, forks, continuations,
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
