# Claims loss during supervised batch handoff

Use the manual `worker-claims-handoff.yml` workflow. The [fixture](../../evals/worker/testdata/claims_handoff.py)
combines the Rust loopback supervisor test driver with the existing
[planned handoff](worker-planned-handoff.md) guard. Both `batch-journal` and
`ecs-loopback-eval` are enabled. The pinned launcher owns the actual Worker
processes and waits synchronously for authorization. Supervisor sessions own
admission separately. They do not spawn a second set of pollers.

[Run 53084094629](https://github.com/auenkr/temporal-rs/actions/runs/53084094629)
passed both jobs at `f626f823094fcd1d1b1a78bbe0bdad9a91732a55` with Go
`6f1263af4e13f70502187053004d4680d582e043`. Go → Rust → Go and Rust → Go → Rust
each stopped at exactly four and eight cancellations. All four cutovers followed the same sequence.

1. Confirmed the launcher reaped the original PID and checked its absence.
   The fixture created a synthetic never-sent claim and stopped the separate
   loopback PostgreSQL claims instance. Both release and peer acquisition
   returned unavailable. Both old supervisor processes were joined.
2. Restarted the same database and verified unchanged owner, epoch and backend.
   Acquisition and explicit recovery were denied with the claim present.
   Removing just the fixture's known never-sent reservation still left the
   peer denied. No replacement had launched and no release receipt existed
   for that epoch.
3. Recovered the exact old owner and epoch explicitly. A fresh admission
   succeeded. Replaying recovery returned `already-released` without changing
   the successor. Only after the batch guard and a fresh ownership check did
   the launcher proceed. Each sequence ended with three distinct receipts.

Both jobs reported 11/11 on attempt three with two excluded controls. The
journal and history checks verified attribution and unique cancellations.
SQL independently counted 14 executions, current rows, histories and visibility
rows, with 11 canceled and three completed. See `claims.log`, `summary.txt`
and `sql-*.txt` in the two run artifacts.

[Initial run](https://github.com/auenkr/temporal-rs/actions/runs/53081785774)
missed the second checkpoint in the Rust-first sequence before fault two.
[Paced run](https://github.com/auenkr/temporal-rs/actions/runs/53083339481)
recovered all four times but reached only 10/11 at the 110-second observation
limit. The final disposable SDK requests 0.125 operations per second and
allows 180 seconds for the outer count poll. Guard deadlines, exact counts,
nested waits and fencing remain intact. The final follow-up changes the
branch trigger to manual dispatch and records evidence.

This exercises a cooperating launcher and explicit intervention with known
fixture evidence. Never clear a claim for an unknown provider outcome.
Temporal and the batch journal stayed available. Simultaneous loss of both
databases, arbitrary process crashes, shared polling and automatic failover
are outside this test. No production change was needed.
