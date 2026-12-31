# Forward wait cursors through Continue-As-New

The history_close fixture signals an SDK workflow and observes a close-only
poll. That signal can wake an all-event poll before Continue-As-New. Reuse
the forward reset wait harness instead. Start a task on a private queue,
hold its token across the swap and save the running cursor through event 3.
Allow a minute for the task so the existing swap and timing probes fit.

After both requests are sent without explicit run IDs and remain pending
for 500 ms, complete the task with Continue-As-New. One write yields task
completion at 4 and continuation at 5. Check [4,5] for all events and [5]
for close only against the explicit original history. Both must exhaust.
Replay both filters with the original ID and with no ID. A conflicting
successor ID must return the pinned run mismatch error. Follow the close
link to the new run and verify the backlink on its start. Leave its task
scheduled to compare fresh current and explicit reads against [1,2].

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 selects the cursor run
before refreshing a running wait in service/history/api/getworkflowexecutionhistory/api.go.
The send barrier observes client payloads and pending calls, not server internals.

[Actions run 53043456732](https://github.com/auenkr/temporal-rs/actions/runs/53043456732)
passed at 73a9a5cae on disposable PostgreSQL. Both Go controls and both
mixed handovers logged all=[4,5] close=[5] replay=ok current=successor.
From issuing task completion until both responses, Rust → Go took 14.39 ms
and Go → Rust took 45.12 ms in this run. The shared reset cases passed.
No runtime change was needed.
