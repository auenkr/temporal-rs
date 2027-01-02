# Scanner cleanup after a committed deletion loses its reply

Base `23808135df34e02b78a8ed5d26c8a8c70d3f128f` and Go `6f1263af4e13f70502187053004d4680d582e043`. Both public Actions jobs used private synthetic namespaces and disposable PostgreSQL. The temporary push triggers were restored immediately.

## Interrupted activity and fresh scan

[Run 53151206241](https://github.com/auenkr/temporal-rs/actions/runs/53151206241) passed at `44b8f3a9466c260576643a0e36f6e111775bad03`. [Artifact 18405334901](https://github.com/auenkr/temporal-rs/actions/runs/53151206241/artifacts/18405334901) contains both heartbeat exchange rounds, scanner unit tests, Worker logs and runner formatting. To reproduce, use the scoped retention job environment and run `SCANNER_CLEANUP=1 bash evals/scripts/scanner-owner.sh` from the checkout root. The test binary uses the existing batch-journal feature for SQLx availability only.

Each of Go → Go, Go → Rust, Rust → Go and Rust → Rust used the real scanner decision code with test inventory adapters. A separate database named temporal_scanner_orphans held 101 synthetic live rows, one eligible orphan and two unrelated sentinels including an orphan with the same ID in another scope. The fixture supplies synthetic mutable state responses and validates the branch token before permitting the scoped SQL operation. The test driver compares every surviving tuple with a frozen copy in both directions.

1. Block the second page until History records 100 successes, page 1, token 1 and the sender identity. The Go test adapter explicitly publishes the locked scanner snapshot. Rust uses its registered activity heartbeat path.
2. Allow the scanner to inspect the orphan. The SQL function deletes one matching row and records its affected count in the same transaction. Withhold the reply. Confirm the commit from another connection and verify that History still reports the first checkpoint. Kill and reap only that test poller before launching the successor.
3. After the heartbeat timeout the successor resumes at the two remaining entries of the frozen scan, including the stale orphan. The repeated delete affects zero rows. The activity finishes on attempt two with 102 successes across both pages.
4. Reap the receiver and start another poller for a fresh inventory pass. It completes on attempt one with 101 successes. The receipt count remains two and their sum remains one. All 103 protected rows match at all three observation points in all four cases.

Go and Rust both retry the operation. The SQL predicate provides idempotence under this fault. These results do not establish exactly-once dispatch, or prove production branch-tree deletion under concurrent forks or a lost response from a real persistence backend.

## Automatic registration and scheduled execution

[Run 53150839957](https://github.com/auenkr/temporal-rs/actions/runs/53150839957) passed at `ffea31f77e2e5ba3a2448bd42080ed246d10fbe8`. It used the existing injected Rust server fixture with pinned Go History and Frontend and the manual cron scenario. Worker PID 21042 automatically created scanner workflow run `01a2d1a5-2896-77d4-832c-ec891c898f1b`. Its standard twelve-hour schedule and single start event stayed unchanged through all three reads. A separate fifteen-second chain exercised the registered workflow and activity without waiting for the normal schedule. The first pass saw an empty inventory. The successors removed the authorized terminated execution and then its orphan branch. The fixture recorded one exact Admin deletion, unchanged outside inventory, protected running successors and clean shutdown. See [scheduled retention](worker-retention-cron.md) for the fencing checks.

No scanner runtime discrepancy was observed. This covers scoped startup and a synthetic reply-loss boundary separately. It leaves stock shared registration, automatic role selection and real storage interruption outside the evidence. No production setting, supervisor, scheduler or History runtime changed.
