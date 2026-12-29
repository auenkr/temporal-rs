# Two-cluster restore after loss of the ring owner

Manual worker-restore-live.yml path `transfer` builds on f144e7dc3. [Actions 52599381873](https://github.com/auenkr/temporal-rs/actions/runs/52599381873/job/162761015334) passed in 95.31 seconds of test time on 68fb5e177. Artifact 18176654893 contains the lifecycle log, Worker logs, attempt-one.pb and both tokens. The final branch removes the temporary push trigger and formatter writes. The runner produced no formatting diff.

## Ownership and recovery

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 supplied the two clusters, including replication Workers. The Go ring ordered addresses 9244, 9242, 7239 on loopback for control UUID 4665c1c2-e04c-4fbb-968f-398a2f5c5c2d. The last host served replication only. Both Rust hosts used normal ring allocation at count one on the isolated control namespace. Stock startup remains unchanged.

1. Matching reported the sole initial workflow and activity pollers as temporal-system@rust-global-19953@evals-restore-control. The disposable visibility barrier held the second page. PostgreSQL recorded schedule 5, attempt one, the same owner, progress 1/3 and the exact 170-byte continuation token.
2. The second Rust process joined before the kill. Both processes observed three members. Port 9244 held one allocation and 9242 held zero. After SIGKILL of PID 19953, the existing process at 9242 observed two members and one allocation.
3. PID 20001 presented the identical page token in its own barrier directory before release. History attributed the retried refresh to temporal-system@rust-global-20001@evals-restore-control on schedule 5, attempt two, with heartbeat timeout. Completion ran there on attempt one. Workflow task completions followed A, B, B. Final stats preserved the original start time and counted 3/3 with zero skips.
4. Both PostgreSQL stores had the exact three executions before restore. Both Go Frontends recorded exactly one successful refresh per expected tuple. Both Admin reads reported restore 7bedc718-1f48-44c2-baaa-35499cbdbd4f completed with increased config version and close time. The parked Operator workflow never started a task.

The test selects addresses so both scoped hosts outrank the replication-only host. It covers Rust-to-Rust transfer after a durable page boundary. It does not cover interruption inside a refresh RPC, arbitrary host eligibility, Go takeover, or default system polling. Successful receiver receipts do not count failed RPCs.
