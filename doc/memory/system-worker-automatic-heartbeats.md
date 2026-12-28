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

## Graceful per-namespace shutdown

After fc169f619 take 0da534658 (probe), 19e7d26a9 (runtime), and 643478831 (exhaustive request and Clippy gate) on wip/m6-lease-shutdown. Preserve the exhaustive ShutdownWorkerRequest when combining with M7's separate global reporter changes.

Pinned Go SDK v1.51.0 internal/internal_worker.go sendShutdownWorkerRPC sets shuttingDown before collecting its last heartbeat. ShutdownWorker in go/service/frontend/workflow_handler.go forwards that snapshot to Matching only. The expected registry state on graceful exit is ShuttingDown. A separate RecordWorkerHeartbeat would renew History and change the deadline.

Baseline 52240026598 on 0da534658 showed ShuttingDown in Go job 161547126116. Rust with Go peers (161547126119) and all Rust (161547125650) still showed Running after successful exit. Both returned timestamps from before SIGTERM. The fix retains the periodic reporter's group, start time and previous timestamp and sends its final snapshot on the existing shutdown call. Run 52241454438 passed all three on 19e7d26a9.

Final Actions 52242586883 on 643478831465c17b8a0e592c34f477f6fb18b685 passed all three, including temporal-workflow all-target Clippy with warnings denied. The Rust Worker jobs also passed the separate synthetic History swap regressions.

| Worker | Peers | Job | Artifact | Final status | Run expired in place |
| --- | --- | --- | --- | --- | --- |
| Go | Go | 161555257723 | 18028417838 | ShuttingDown | 01a2bb6ddb867b24ad1721114f959ea3 |
| Rust | Go | 161555257955 | 18028412631 | ShuttingDown | 01a2bb6e4b9170abbf9b2641b0ef6c92 |
| Rust | Rust | 161555258106 | 18027958835 | ShuttingDown | a2a83575f37c4824b76ed740d6d049d2 |

TestAutomaticWorkerLease stops the Worker by SIGTERM after the second automatic beat and requires exit code zero. DescribeWorker must retain the identity, instance, grouping key, queue, PID and start time with a final timestamp inside the stop window. The three peer PIDs stay fixed. The PostgreSQL group remains active with the original deadline until expiry, then inactive in the same run without a logical timer. Scope excludes crash, concurrent heartbeat delivery during shutdown, registry eviction and global aggregation.
