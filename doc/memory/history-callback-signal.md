# Signals on workflows with completion callbacks

At pinned Go `6f1263af4e13f70502187053004d4680d582e043`, see
`service/history/api/signalworkflow/api.go`. The request ID is checked
before adding a signal. A matching retry is a no-op. A signal can require a
new workflow task but does not activate a completion callback.

[Baseline 53271797271](https://github.com/auenkr/temporal-rs/actions/runs/53271797271)
at `de894a1ea9a9c8c5430b422ac6fdea48ccb750b1` replaces the historical
callback_handoff expectation of Unimplemented with the same positive check
on both owners. Go returned identical links, kept next event 4 after the
second call, and delivered one callback. Rust rejected pass 1 with
`Unimplemented` and `a write requiring the CHASM runtime`. The direct
History RPC uses no automatic retries, and the isolated HTTP receiver is
restricted to the existing loopback allowlist. No scheduler is needed to
reproduce the write guard.

After normal validation, parent matching and deduplication, the running
signal path calls `prepare_callback_workflow_task` before adding the signal.
It checks the persisted callback tree, including the existing internal token
validation. Only standby completion callbacks qualify. On a running workflow
the helper leaves their nodes and tasks unchanged. Transaction cleanup
resets the flag. Arbitrary writes retain the generic tree guard.

Run Evals with `scenario=callback_handoff iterations=1 frontend=go
history=rust matching=go worker=go`. The first fixture signals before the
first task and returns to Go for close. The idle fixture completes a task
without commands on a unique queue before takeover, signals and closes on
the selected History owner. Start the SDK poller only after the duplicate
request and the SQL check. Require identical callback rows across the
signal, no early delivery, one signal with matching request ID and payload,
correct task scheduling and a workflow result obtained from that signal.
The receiver checks the invocation task before acknowledging. Verify
persisted success, restart, reacquire the shard, read full paginated history
and check for additional deliveries. This checks one delivery with a
successful acknowledgement. It does not establish crash-safe exactly-once
HTTP delivery or exercise scheduler permits or Nexus ingress.

[Verification 53271985230](https://github.com/auenkr/temporal-rs/actions/runs/53271985230/job/164974539303)
passed at `fc3067e875e6a01f0d30904e67b89430e1263a05`. All nine selections
passed, four with Go History and five with Rust History. Across 18 isolated
runs, the two requests yielded one signal per run, next event 4 or 7,
six or nine final ordered events, and one HTTP delivery per run. The
existing rejection, update closure and concurrent callback checks passed.
The separate retry, multi-callback, timer and callback-start selectors
share the pending-task signal assertion and were not run in this comparison.
