# Mixed restore ownership across two live clusters

Manual worker-restore-live.yml path `mixed-transfer` runs both directions with independent PostgreSQL database pairs. Base bcf589dc7. [Actions 52601520584](https://github.com/auenkr/temporal-rs/actions/runs/52601520584/job/162768354850) passed on 60cd372f1 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Artifact 18179687679 contains separate go and rust directories named by the initial owner. Each includes the SQL activity row, both tokens, lifecycle and service logs. The runner produced no formatting diff. The final workflow removes temporary push and formatter steps.

## Registration scope

Stock Go registers restore on the global Worker. The disposable Go adapter registers the same workflow and activities on the isolated control queue through the pinned PerNamespaceWorkerManager. It matches the exact local control name and UUID and checks allocation and multiplicity. Only this scoped process uses the adapter. Go's own resolver, allocation, membership notifications and SDK lifecycle control polling. The page barrier limits visibility to one execution and holds the next listing. The cross-cluster Admin client stays intact. Rust uses the scoped replicated constructor with ring placement. Neither production registration nor startup guards changed.

## Observations

* Go to Rust ran in 83.84 seconds. Go PID 20933 on port 9257 transferred to Rust PID 20958 on 9258. Restore 4b29ffab-82f6-4be0-ac00-8833258c825c completed on both clusters.
* Rust to Go ran in 94.97 seconds. Rust PID 22136 on port 9240 transferred to Go PID 22159 on 9243. Restore 6bb9e484-9f7f-44ad-990e-4779fef95dfd completed on both clusters.

Each initial owner held a PostgreSQL schedule 5 checkpoint at 1/3 on attempt one. Both hosts reported three members including the replication host at 7239. The initial owner held one allocation and the successor held zero. After SIGKILL, the same successor saw two members, gained one allocation and presented the exact 170-byte page token before release. History required attempt two with heartbeat timeout on schedule 5, then completion on attempt one. Workflow tasks followed the initial owner once and the successor twice. Stats retained the initial timestamp and finished 3/3 with zero skips.

Both stores contained the same three execution IDs before each restore. Each Go Frontend recorded one successful refresh per expected tuple. The original parked Operator job remained pending. These checks cover durable page boundaries and selected ring addresses. They do not cover loss inside a refresh RPC, failed RPC counts, arbitrary placement, or stock system queue takeover.
