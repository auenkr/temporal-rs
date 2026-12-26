# Frontend Admin repair, health and import

The tested branch `wip/m6-admin-export` at `6a1bb07e0ec5bfeb9366be1b146d9cc8f80c173b` includes `e4a77e11c` and `456204a1`. Cluster upsert and removal are separate work. Preserve the peer client and namespace executor wiring when integrating those changes.

## Reproduce on Actions

Dispatch `namespace-smoke.yml` with `global_restore=true` and `remote_namespace=true`. Use a separate branch pointing at the same SHA for a concurrent default smoke because the workflow cancels earlier runs by ref. The two-cluster harness uses disposable PostgreSQL databases and a real Go peer. It replaces only the local Frontend on port 7233, going from Go to Rust and back to Go. This fixture needs both clusters and does not use the standard single-cluster trace overlay.

Run `51994015934`, job `160758586735`, passed. The single-cluster comparison matched 139 Admin replies, including 36 successful requests. Each of the three global phases verified the following.

- Nine remote lookup cases compared successful namespace messages with the peer and error codes and messages with the Go baseline. Read-only run `51991853420` also passed on `d6ef7250c`.
- One serving History host supplied five checks. The fixture compares enforced and unenforced state across host, service and aggregate. ResendReplicationTasks returned Unimplemented as in pinned Go.
- Local and relayed repairs on fresh namespace IDs created, updated and rejected stale replays, with persistence readback after each change. Invalid requests and shadow comparisons left no namespace. Generated prost types drop unknown fields, so shadow comparison uses dynamic descriptors. The fixture drops field 100 in one payload and also checks a known field difference.
- Invalid import requests failed before persistence. A terminated run supplied two raw batches. Each staged batch returned a continuation token, an empty final request committed the target and returned an empty token, and both exported target blobs matched the source exactly.

## Pitfalls and limits

Runs `51993426633` and `51993857095` stopped at the Go export because Admin rejects four zero range fields. Specify the namespace failover version at the exclusive lower bound for these global executions. Keep the first event in the import. The earlier Rust build `51992608750` required explicit conversion between wire and persistence blobs.

Operator repair keeps receiver-local config. A removed-peer update fences delayed older additions. A duplicate create during an authoritative UPDATE must trigger a fresh metadata read through the bounded Unavailable retry loop. Legacy delivery retains its duplicate outcome. The store test covers local rules and removal fencing. The live comparison does not induce a concurrent metadata race, a custom repair policy, a multi-host outage, or a search-attribute alias migration. The import check uses Go History throughout.

The default namespace smoke `51994167389` and CI `51994062052` also passed on `6a1bb07e0`. CI included the production swap and isolated Worker controls. The dedicated SDK step was skipped.

## Admin trace and known gaps

The same `global_restore=true remote_namespace=true` selector on `7752203399e1141cf6d8cdc4b1f39ff8ddb71edd` produced `admin-trace` in run `52000683785`. The pinned descriptors have 52 Admin methods. Each local side made 139 calls. The local Rust process is the namespace example. Each two-cluster phase made 48 calls to the production server on 7233. The client overlay verifies the final peer, and the harness checks the PID, executable, command line and listening socket before and after each window. Peer reads on 8233 do not count. Keep these per-phase records separate from standard scenario evidence and from other commits.

50 methods matched by full name, scenario and final code, including 28 with OK. AddOrUpdateRemoteCluster and RemoveRemoteCluster belong to the bootstrap fixture. Run `51999918231` showed Go returns Unknown on missing streaming metadata. The public Admin handler now preserves that wire behavior for missing and malformed IDs. Both messages are asserted exactly. This does not change the internal History decoder. CI `52000686491` found a fixed-size slice lint in the start test and formatting in the updates scenario inherited from the integration base. `d9f4a46c8` includes both corrections.

Of the 22 methods with errors only on `775220339`, one is unconditionally unavailable in pinned Go. `ResendReplicationTasks` always returns Unimplemented in `go/service/frontend/admin_handler.go`. The other 21 have success paths in source. These prerequisites describe potential positive fixtures, not measured successes.

| Prerequisite | Methods |
| --- | --- |
| Valid cluster and shard headers, live peer and acknowledgement | StreamWorkflowReplicationMessages |
| Disposable namespace with an available alias slot, a restore in progress, a migratable schedule or a valid system batch request respectively | AddSearchAttributes, CloseNamespaceRestore, MigrateSchedule, StartAdminBatchOperation |
| Loaded partition or valid serialized History task and matching key | DescribeTaskQueuePartition, AddTasks, RemoveTask |
| Existing execution, version history and appropriate replication state | GenerateLastHistoryReplicationTasks, ReapplyEvents, RebuildMutableState, RefreshWorkflowTasks, SyncWorkflowState |
| Real replication task info, typed legacy queue or existing history queue | GetDLQReplicationMessages, MergeDLQMessages, PurgeDLQMessages, GetDLQTasks |
| Disposable queue key and system workflow, then a real job token and a running job for cancellation | MergeDLQTasks, PurgeDLQTasks, DescribeDLQJob, CancelDLQJob |

Do not count missing-key Internal or absent-queue Unavailable on GetDLQTasks as a successful queue read. CloseShard OK here uses an unowned shard on a disposable cluster and proves forwarding only.

## Successful replication stream and reconnect

`wip/m6-admin-history-stream` at `dbdf9aa796e639ddd9b8cb37888e8d19fdc3d73e` passed `namespace-smoke.yml` with `global_restore=true remote_namespace=true` in Actions `52003210527`. The `admin-trace` artifact has raw wire completions, proofs, a descriptor inventory, the paired report and per-phase targets. CI `52002006442` on its parent branch `d9f4a46c8` passed the check job including Clippy and Go harness checks. That parent predates the stream fixture.

The first attempt `52002350494` timed out in Go without identifying the terminal HistoryV2 task. The passing fixture selects HistoryV2 explicitly and waits for a real inbound watermark before creating a workflow. The two changes were tested together, so the timeout alone does not identify its cause. The relay forwards actual standby metadata and unmodified batches on shard 1. It forwards the receiver's sync state, half-closes after an acknowledgement covers the termination task, requires clean EOF and reads both histories in full. The next round requires a new incoming stream. No synthetic acknowledgements or task IDs are used.

| Active Frontend | First terminal task → ack | Reconnected terminal task → ack |
| --- | --- | --- |
| Go | 1048589 → 1048590 | 1048601 → 1048604 |
| Rust | 1048629 → 1048631 | 1048644 → 1048645 |
| Go return | 1048671 → 1048672 | 1048684 → 1048686 |

All six source and standby pairs contained identical three-event histories. Each production phase recorded 50 Admin calls, including two successful streams and the two exact Unknown validation errors. Each local side recorded 139 Admin calls. Across these two distinct fixtures, 50/52 names paired, 29 had OK and 21 had only errors. This moves the stream out of the table of outstanding positive probes, leaving 20 potential positive paths and one Go Unimplemented method. The two cluster lifecycle operations remain outside this selector. The observed wire acknowledgements do not prove a durable checkpoint or transition-history replication.
