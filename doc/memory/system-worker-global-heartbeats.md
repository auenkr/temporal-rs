# Global System Worker heartbeat aggregation

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` shares GetSystemClient
across the default and dedicated workers in service/worker/worker.go and
parentclosepolicy/processor.go. The poll identities need not be identical:
the Go parent-close processor used the membership address, while default
and DLQ used the host name. Each had its own instance key but all three
reported the same host grouping UUID.

[Control 52240775323](https://github.com/auenkr/temporal-rs/actions/runs/52240775323)
at `2e36de240` on `fc169f619`: Go job 161549488618 passed. Rust job
161549488944 saw all three pollers but no corresponding Worker heartbeat
in 145 seconds. No synthetic heartbeat request is sent by the evaluation.

For integration after M6 shutdown `19e7d26a9`, take `2e36de240` then
`9d2046860` together, not the intermediate composition merge. Preserve
M6's separate `643478831` cleanup to the exhaustive ShutdownWorker request.
Global creates one group per set of queues that start and drain together.
The last queue to register sends one batch immediately and every 60 seconds.
Weak references avoid retaining stopped pollers. Each reporter still owns
its poll instance key, start time, previous beat and final Matching snapshot.
Standalone per-namespace reporting remains opt-in. A disabled namespace
capability suppresses registration.

[Actions 52241971278](https://github.com/auenkr/temporal-rs/actions/runs/52241971278)
passed at `9d2046860d0f64f36a61bd153a62dd9f5e5e5536`. Go job 161553290645
(artifact 18028182400) and Rust job 161553291001 (artifact 18029615427)
checked executable and service identities, pollers, ListWorkers with system
workers included, exact DescribeWorker readback, three distinct stable
instance keys in one group, a 55–65 second recurrence, one active PostgreSQL
root for that group, and three ShuttingDown snapshots retaining the keys
and start times. Rust PID 14162 reported group
`5dcdbad1-8945-472d-9f5e-dcd699ae1218`. All 42 workflow library tests passed.

Both lanes use Go Frontend, Matching and History. Go uses temporal-system;
Rust uses the dedicated evals-global namespace. The check targets default,
DLQ activity and parent-close queues, not scanner coverage, SDK metrics,
live reconfiguration or concurrent hosts. It checks observable grouping,
not network packet counts. The 35-second minimum timeout is shorter than
the tick; a stable group key does not imply continuous lease ownership.
