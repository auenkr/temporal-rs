# Live retry readback for the remaining-execution heartbeat

[Actions 52511507357](https://github.com/auenkr/temporal-rs/actions/runs/52511507357)
passed at `841d9cf944644edc40d6dfe676be1df80145e737` over `01c67503a`.
[Artifact 18140981797](https://github.com/auenkr/temporal-rs/actions/runs/52511507357/artifacts/18140981797)
retains the two matching outcome traces, timestamped retry log, service
logs, visibility snapshots and formatting applied before compilation.
The runtime dependency is the [heartbeat fix](worker-ensure-heartbeat.md)
in `7b28775ac`. This follow-up changes only the evaluation and tests.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` ran Matching,
History and Frontend on loopback. The harness checked all three binaries
and created evals-reclaim-full with a random description. The standalone
Go and Rust activity Workers checked the new namespace ID and description
before polling in sequence. Neither a system Worker service nor a deletion
workflow ran. A test workflow scheduled only EnsureNoExecutionsAdvVisibilityActivity.

Each Worker performed eight real reads against the same separate, SELECT-only
PostgreSQL fixture. Its synthetic target ID selects six executions, independent
of the randomly allocated server namespace ID. The seven-row fixture did not
change. The disposable cluster used its own writable History and visibility
databases. An observer with SELECT on activity_info_maps decoded the persisted
ActivityInfo for the exact workflow and run in read-only sessions.

* Pending attempts 2 through 8 each exposed count 6 and a strictly newer
  heartbeat timestamp. All 14 Frontend reads matched the corresponding SQL
  heartbeat payload and time. Both views had retryable ExecutionsStillExist
  with detail 6. The scheduled event ID stayed fixed.
* Attempt 8 returned non-retryable NoProgress with detail 6 before the
  nine-attempt ceiling. Each history linked one schedule, one final start
  under the expected identity and one terminal activity failure. The probe
  workflow failed as expected and both pending state and SQL row cleared.

This covers persisted retry state under live Go peers with a two-second
retry interval. It does not cover History restart, Worker replacement,
Rust server peers, transport faults, or production queue readiness.
