# IsVersionMissingTaskQueues with real Matching reads

Branch t3/worker-version-backlog from 5c073dbc5. Ordered picks b762d29e, 61a03d100, 6f25a741c, 80257a4ff. Preserve the destination workflow selector. Actions 52287056848 job 161701050821 artifact 18048065968 passed at 80257a4ff9fc9b624a976695c72c75c439f11d41. Earlier runs 52285237292 and 52285455827 failed formatting gates.

The Worker reads both synthetic version histories and compares queue names **and types**. For each removed pair, legacy DescribeTaskQueue checks the current v31 version. If not reassigned, enhanced DescribeTaskQueue targets the workflow root, selecting the removed type and v32 version as a build ID. A nonzero add rate or approximate backlog makes that queue required. No writes in the provider.

The Actions-only fixture seeds routing and one pinned synthetic workflow task in disposable Go Matching. Go 6f1263af4e13f70502187053004d4680d582e043 provides the version descriptions and its unmodified checkForMissingTaskQueues and isTaskQueueExpectedInNewVersion helpers via a test adapter. Rust uses its routed Matching client. Both evaluated probe-queue before and after Worker restart (PIDs 40389 and 40533).

| Candidate | Workflow backlog / rate | Activity backlog / rate | Go and Rust |
|---|---|---|---|
| Missing workflow type | 1 / 310.442078 then 1 / 0 | 0 / 0 | true |
| Missing activity type | same | 0 / 0 | false |
| Both types retained | same | 0 / 0 | false |

The second phase waited for rate decay, isolating backlog alone. All ten reads, four startup probes, fourteen excluded histories with zero pollers, component tests, formatting and Clippy passed. No default polling or live deployment operations. Add-rate-only, reassignment, controller failures and transient RPC errors remain unverified.
