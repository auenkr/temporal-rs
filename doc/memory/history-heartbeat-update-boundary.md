# Update admission: withdrawal and detached deadline

Separate candidate on b57f74af. Select `heartbeat_update_boundary: true`
without `heartbeat_recheck`. This runs two inline Update-first cases instead
of the combined matrix, not an additional copy of the signal suite. Keep the
pin, Go peers, service checks, five Go and three Rust capture gates, reload
and rollback tests. Each owner must emit both exact boundary markers.

`whn-withdraw` returns 100 then 0 for the rollout property. Before sending
the duplicate, require those two reads. At close require no further reads,
no timeout lookup and no Matching send. `whn-deadline` returns 100 twice.
The disposable timeout getter returns one second before detached task entry
and four seconds after it. A fresh owner-specific file in RUNNER_TEMP marks
entry into Go's goroutine or Rust's spawned future, not the lookup itself.
Require just one timeout read, value four, and one accepted notification with
2500–4100 ms remaining at pinned Go Matching. This verifies the propagated
deadline, not a four-second stall or the live config file polling cadence.

Both cases reuse the inline successor queue/token, A/duplicate A/B counter
deltas, unchanged pre-signal row, later signal, linked acceptance/completion
and terminal history checks, and zero durable outbound rows. Only disposable
builds are instrumented. No production edits. The isolated signal fix run
52078673490 and combined run 52079548059 were in progress when prepared;
neither is evidence for these new cases. Await paired Actions results.

Coordinator confirmed Actions run 52080662938 queued at trigger commit
5fd92791038a44a46a296909254f81cd89b8aa3e (fixture 824f41f9). Status pending:
neither owner has a confirmed result. Do not redispatch.
