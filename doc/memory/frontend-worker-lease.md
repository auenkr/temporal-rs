# Public durable Worker heartbeat takeover

Apply 1f8215097 then f6fd62310 on 5e265e682, after the History implementation described in history-worker-state.md. The production Rust Frontend previously injected an unsupported WorkerService. The generated History client now routes WorkerService.RecordHeartbeat via the proto business ID worker_grouping_key and namespace ID. Existing Frontend validation, parallel Matching update, Matching error precedence and stripped History payload remain in place. Pinned Go is 6f1263af4e13f70502187053004d4680d582e043.

Actions 52231337539 passed on f6fd6231025313b6637d6b001672421748d578e5. Artifact names use Frontend then initial History. Matrix job names use initial History then Frontend.

| Frontend | History | Job | Artifact |
| --- | --- | --- | --- |
| Go | Go → Rust | 161519649817 | 18023523616 |
| Go | Rust → Go | 161519649921 | 18024248040 |
| Rust | Go → Rust | 161519649769 | 18023484416 |
| Rust | Rust → Go | 161519649396 | 18023543464 |

TestFrontendWorkerLease (frontend_worker_lease) checks public peer 127.0.0.1:7233 and exact DescribeWorker heartbeat equality for every instance, including the mixed-key batch rejected with InvalidArgument and message “worker heartbeats must have the same grouping key”. An empty key succeeds. Neither control creates a durable group. Same-key pairs renew a shared lease. The direct fixture's PostgreSQL checks cover separate groups, stable run through replacement, extended deadline, stale timer, expiry in place and a fresh run after reuse. Executables and PIDs verify only History changes. Go Matching and Worker remain stable.

Run 52229114456 passed all live assertions and unit tests but failed the final formatting gate. The corrected run enforces formatting before each build and passed 12 Frontend worker tests and 54 client tests. No full workspace CI claim. This covers a local namespace, enabled durable heartbeats and transition history, 35s timeout and sequential replacement. It leaves concurrent failures, Rust Matching, cross-cluster failover and retention deletion unverified. WorkerService remains separate from the HistoryService inventory.

## Rust Matching follow-up

After 9c3b14e51, evaluation-only pick b849efdbb6246ad4acf21cec2abb1c5bb5b7752a passed Actions 52232828132 on the first attempt. Use frontend-worker-lease.yml with matching=rust for these four lanes. Manual dispatch defaults to Go. Artifact suffixes now give Matching, Frontend, initial History in that order. The original Go Matching evidence above is from a different revision with the same production code.

| Frontend | History | Rust Matching PID before and after | Job | Artifact |
| --- | --- | --- | --- | --- |
| Go | Go → Rust | 28758 | 161524328366 | 18025112029 |
| Go | Rust → Go | 29417 | 161524328084 | 18024483176 |
| Rust | Go → Rust | 28903 | 161524328383 | 18025616577 |
| Rust | Rust → Go | 29637 | 161524328239 | 18024663976 |

All lanes checked the Rust executable and stable Matching PID, exact public DescribeWorker readback for all 11 entries per lane including both mixed-key entries, the same rejection and no durable writes for controls, and the full lease lifecycle above. The workflow also passed 12 Frontend worker and 54 client tests. No production divergence surfaced. Only History restarted. This leaves Matching restart, Rust Worker, concurrent failures and cross-cluster behavior outside the comparison.

## Rust System Worker with Rust Matching

On isolated wip/m6-system-lease, d90fd293c combines 65032ccab with M7's verified 76492f06f Worker runtime. Pick only 2564918c4 for the evaluation on a base containing both prerequisites. Actions 52234980133 passed all four lanes on 2564918c4520646e8977c8740cf9de7cd273d14d on attempt one, including 12 Frontend worker and 54 client tests. Set worker=rust and matching=rust on frontend-worker-lease.yml. Artifact labels now give Worker, Matching, Frontend and initial History.

| Frontend | History | Worker PID | Job | Artifact |
| --- | --- | --- | --- | --- |
| Go | Go → Rust | 27237 | 161531120747 | 18024469533 |
| Go | Rust → Go | 28816 | 161531120510 | 18025063592 |
| Rust | Go → Rust | 28514 | 161531120851 | 18024879507 |
| Rust | Rust → Go | 29144 | 161531120908 | 18026446137 |

The worker-batch build uses TEMPORAL_WORKER_BATCH_NAMESPACE for the disposable namespace. Before sending heartbeats the public DescribeTaskQueue response must show exactly one workflow poller on temporal-sys-per-ns-tq with identity temporal-system@rust-worker-<PID>@<namespace>. All four process executable inodes and service arguments are checked before replacement, after History changes and after lease reuse. Only History changes PID. The same public readback, rejection, independent group and SQL timer assertions passed.

The probe sends the heartbeat itself while the scoped Rust System Worker is present. This verifies coexistence during History swaps. It does not establish automatic heartbeat generation by the Worker, execution of a batch, Worker or Matching restart, or coverage of every system component. No runtime fix was required.
