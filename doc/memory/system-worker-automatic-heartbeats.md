# Automatic per-namespace System Worker heartbeats

The earlier public lease probe supplied its own WorkerHeartbeat messages. Pinned Go server 6f1263af4e13f70502187053004d4680d582e043 also emits them automatically. service/worker/pernamespaceworker.go startWorker constructs a namespace client and worker with a temporal-system identity. common/sdk/factory.go preserves the default heartbeat interval. Go SDK v1.51.0 internal/client.go selects 60 seconds and a client grouping UUID. internal/internal_worker.go registers the worker with its poll instance key. internal/internal_worker_heartbeat.go checks the namespace WorkerHeartbeats capability, sends immediately, then sends on the ticker. The durable setting controls Frontend forwarding to History. Activity checkpoints are independent.

On wip/m6-automatic-lease after 2abc90bbb, take 969f9f140, 83308169f and a65478c0b together. First run 52237186779 stopped at compilation because the process ID field is a string. Corrected control 52237497173 on 83308169f showed Go Worker PID 27512 with two observations about 60s apart and two persisted runs. Rust PID 27098 registered a poller on the same Go peer configuration but had zero observations in 95s.

The fix opts the scoped per-namespace Components runtime into reporting when DescribeNamespace advertises support. It reuses the poll instance key and creates a grouping key for that runtime. The reporting future ends with the worker or on Unimplemented. Other RPC errors leave the next tick enabled. The public fixture excludes only a group associated with the expected system poller identity, task queue and PID when checking that legacy and rejected synthetic requests created no other leases.

Actions 52238779872 passed 3/3 on a65478c0bad0e92d9186ef23c6945edcddfd89aa. TestAutomaticWorkerLease sends no heartbeat requests. It checks the workflow poller, executable and service arguments, namespace capability, ListWorkers including system workers, exact DescribeWorker readback, PID, running status, queue, stable instance and grouping keys, a 55–65 second timestamp gap and two active PostgreSQL lease roots with different run IDs. The deliberately short 35-second timeout expires before the next send. The separate TestFrontendWorkerLease regression passed both swap directions across the two Rust Worker jobs.

| Worker | Frontend, Matching, initial History | PID | Job | Artifact |
| --- | --- | --- | --- | --- |
| Go | Go | 6236 | 161543205272 | 18027346736 |
| Rust | Go | 7565 | 161543205228 | 18027587328 |
| Rust | Rust | 6116 | 161543204890 | 18026847710 |

Scope is automatic lease emission by a single per-namespace runtime. Global Worker aggregation, SDK telemetry and resource metrics, shutdown transitions, disabled-capability live controls, and automatic emission spanning a History swap remain unverified. The swap regression still drives its own requests. No full workspace CI claim.

## Combined History and Worker verification

On top of 7cafe4970, candidate 4225dfc6ac4d3017c55b0b331936593dd46a135b incorporates the public lease changes through 65032ccab, then 2564918c4 and 2abc90bbb, then 969f9f140, 83308169f, a65478c0b and fc169f619. The namespace Components implementation already matched the prerequisite. The resulting Worker fixture, Components and workflow Worker heartbeat code match fc169f619.

Actions 52400335905 passed all three automatic emission jobs with pinned Go, Rust Worker on Go peers and all Rust. Both Rust Worker jobs also passed the separate fixture-driven public takeover regression. In all-Rust job 162086851054 the first observation at 10 ms and second at 60.36 s shared the poller PID and grouping and instance keys. The 35-second timeout produced two distinct persisted lease runs. This covers namespace Workers only. Global aggregation and shutdown transitions require separate evidence.

Actions 52400335980 passed all four public lease jobs on the same revision with Go Matching and Go Worker, both Frontends and both initial History implementations. Job 162086851429 passed 12 Frontend and 54 client unit tests. These comparisons are separate from the strict History inventory. The documentation follow-up removes only temporary push triggers from the workflows.
