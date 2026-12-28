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
