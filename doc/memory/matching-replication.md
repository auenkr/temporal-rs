# Matching queue replication and routing

Run evals.yml with `scenario=matching_replication`, one iteration, Frontend, History and Worker set to Go, Matching set to Rust. The harness compares the all-Go baseline with a single Matching swap. It calls the receiving side of ApplyTaskQueueUserDataReplicationEvent directly on PostgreSQL. This does not cover publication or transport between real clusters.

On 030c03c8 with Go pinned at 6f1263af4e13f70502187053004d4680d582e043, run 51931844627 job 160562416333 passed Go and failed Rust. Only the old build had a visible workflow. Both the old build and its compatible default were deleted by replication. Restoring the default indirectly changed the queue clock in Rust to logical tick 1 on cluster 1 instead of tick 0 on cluster 2 at the same millisecond. Go uses the original default tombstone in the queue clock maximum, even though the revived build gets its own newer timestamp. The fixture puts both tombstones ahead of wall time on a disposable queue to make the logical increments deterministic.

The clock repair on 72d04cbc passed run 51933939063, job 160569049436, for three iterations each on all-Go and Rust Matching only. Commit 71f17235 includes the Actions formatting from 3d321b46 and adds the following direct Matching assertions. The trace branch adds the M5 Go client overlay to both the harness and the Go services. Its report requires paired calls from the harness itself, so background service traffic cannot satisfy the gates.

| Matching RPCs | State and behavior checked |
| --- | --- |
| UpdateWorkerBuildIdCompatibility, GetWorkerBuildIdCompatibility, GetBuildIdTaskQueueMapping | Add a unique default build, read exactly one compatible set and require the reverse mapping to contain exactly the new queue. |
| UpdateTaskQueueUserData, ReplicateTaskQueueUserData, GetTaskQueueUserData | Create before loading the root cache, reject a competing version-zero create with InvalidArgument, submit the competing payload to the publisher and read back the original queue at version one. Single-cluster publication success does not prove a remote consumer received the payload. |
| GetWorkerVersioningRules, UpdateWorkerVersioningRules | Insert with the initial token, require a changed token, reject reuse with FailedPrecondition and reread exactly one assignment with the new token. |
| SyncDeploymentUserData, CheckTaskQueueUserDataPropagation, CheckTaskQueueVersionMembership | Apply deployment revisions 3, 2 and 4. Require membership revisions 3, 3 and 4 with reactivation skipped. Wait for propagation using each fresh write's positive queue version. The fixture uses one partition per type and cannot establish behavior under partition lag. |
| ApplyTaskQueueUserDataReplicationEvent | Check compatible build revival, delayed and duplicate snapshots, equal-clock deletion and restoration. Check the full protobuf after restarting the same Matching implementation, then poll the routed workflow with a versioned worker and check its run ID. |

## Paired Actions evidence

Matching 51933942110 on 72d04cbc passed all six jobs, including the Go reference and PostgreSQL, MySQL and SQLite backlog jobs. Those backlog jobs do not exercise the PostgreSQL-only live fixture. The first expanded baseline 51936487934 on e07d05cc showed Go normalizes an omitted ramp to 100 percent. The corrected fixture checks that default and equality of the returned timestamped rule after stale token rejection.

Run 51938116851 job 160582262447 on trace branch 95649230 (M5 b9448575 overlay, same Rust and scenario trees as 5ece9e1d) passed three iterations each. Artifact 17909322730 contains comparison.tsv and both raw traces. All twelve targeted RPCs had equal caller/status sets and counts. Each implementation recorded 18 apply, 6 propagation, 63 membership, 3 mapping, 27 user data reads, 3 compatibility reads, 24 rule reads, 3 publisher, 9 sync, 6 user data writes, 9 compatibility writes and 6 rule writes. Three writes returned InvalidArgument and three rule changes returned FailedPrecondition as expected. All other targeted calls returned OK.

The full window observed 18 methods. Background Frontend PollActivityTaskQueue and PollNexusTaskQueue had OK and Unknown in Go and only Unknown during the Rust swap. These traces include peer restarts and do not establish either polling path's parity or the reason for Unknown. Keep independent polling controls. To repeat the trace use matching_trace=true and scenario=matching_replication on wip/m2-matching-rpcs-trace with iterations=3 and only Matching set to Rust.

## Global publication and recovery

Run namespace-smoke.yml with both `global_restore=true` and `matching_xdc=true`. The selector runs only `xdc-go` and `xdc-matching`. Both use the pinned Go Frontend, History and Worker on two clusters with independent PostgreSQL databases. The latter swaps Matching on both sides. The dynamic config sets three read and write partitions per queue type for this selector alone. The trial returns before the general restore harness swaps Frontend.

Actions 51941588794 passed both jobs on a815f097630fc0ed768a1941b02e4686763e2a7a. Go job 160593157796 delivered workflow run `01a2b224-17e8-7751-b712-45fdaacc9810`. Rust Matching job 160593158037 logged active and standby Matching PIDs 6649 and 6728 and delivered `01a2b225-243a-706c-a4b6-a849213d3870`.

* Both clusters stored revision 1 blue. The probe decoded the PostgreSQL row at the local CAS version and checked its full data against three workflow and three activity partitions per cluster. The source recorded standby acknowledgment through message 1.
* The dedicated standby Go Worker stopped while both Matching services stayed up. SyncDeploymentUserData published revision 3 green. ReplicateTaskQueueUserData then published a duplicate green and stale blue. The harness decoded all three ordered source queue payloads and checked namespace, queue and full data. The standby propagation request for its next version reached DeadlineExceeded and its loaded partitions and database still held blue.
* Restarting the standby Go Worker released a pending propagation check. Both runs acknowledged through message 4 with an empty namespace DLQ. The standby database and six loaded partitions matched the green source snapshot after stale delivery. Independent local CAS counters are checked against each local row, not against each other.
* After promoting standby to failover version 2 with forwarding disabled on the probe calls, the versioned green worker received a task token for the exact workflow and run IDs. The harness terminated the workflow after dispatch. It does not test workflow completion, an individually stalled child partition, multiple Matching hosts per cluster or a mixed-language pair of Matching servers. Lag is introduced at the cross-cluster consumer.

## Mixed Matching and single-child lag

Both matrices passed first attempt on 994444e0ade55891e26b1a60b7e67143dc8fb760 with Go pinned at 6f1263af4e13f70502187053004d4680d582e043. Use namespace-smoke.yml with `global_restore=true` and one of `matching_xdc=true` (unmodified servers, run 51942781924) or `matching_child_lag=true` (one held standby child, run 51942754120). Use separate refs for concurrent runs because this workflow cancels older runs on the same branch. Direction denotes active sender to standby receiver before promotion. Frontend, History and Worker stay Go throughout.

| Matching direction | Unmodified job | Held child job |
| --- | --- | --- |
| Go → Go | 160596917912 | 160596825291 |
| Go → Rust | 160596918268 | 160596824875 |
| Rust → Go | 160596918215 | 160596825375 |
| Rust → Rust | 160596918231 | 160596825306 |

All eight trials kept the consumer outage, ordered green, duplicate green and stale blue publications, source acknowledgment through 4, empty DLQ and versioned dispatch checks. The child trials additionally used an Actions-only Go build overlay or a temporary Rust include in the disposable runner checkout. Each pauses cache installation after the parent response on the named standby workflow child `/2`. The active server receives an empty gate path. The hook does not change the propagation RPC, storage, acknowledgment or dispatch logic.

After acknowledgment, PostgreSQL and five resident caches were green at local row version 4. Only workflow child 2 remained blue at version 1. The short propagation RPC for version 4 returned DeadlineExceeded after two seconds. The harness reread all six caches and disk, required the earlier wait for version 2 to still be outstanding, then released the child. The earlier wait succeeded, propagation to the final version succeeded and all six loaded caches matched the stored green protobuf. After failover the green poll returned the exact new run and task token. These tests use one Matching host per cluster. They simulate a delayed cache installation and do not cover host loss, partition reassignment or workflow completion.

## Cassandra primary with PostgreSQL visibility

The two global Matching matrices passed on the first attempt at c187e62521bb6786a0caa39dfdc24c79c61ddbbf (M4 16d877fc3 plus bfb4ae29c and the Cassandra fixture). Go remains pinned at 6f1263af4e13f70502187053004d4680d582e043. Frontend, History and Worker run Go on both sides. Dispatch namespace-smoke.yml with `global_restore=true matching_cassandra=true` for unmodified servers (51945023434). Add `matching_child_lag=true` for the isolated standby workflow child delay (51946305388). Use distinct refs if running concurrently.

| Matching sender → receiver | Unmodified job | Held child job |
| --- | --- | --- |
| Go → Go | 160603934692 | 160607952293 |
| Go → Rust | 160603934599 | 160607952443 |
| Rust → Go | 160603934650 | 160607952541 |
| Rust → Rust | 160603934271 | 160607952573 |

The runner installs only the two visibility databases in PostgreSQL. The primary stores use independent `global_active` and `global_standby` keyspaces in Cassandra 4.1. Direct CQL reads check the full `task_queue_user_data` protobuf and local row version at empty build ID, and decode queue type 1 in message ID order during the consumer outage. The source retained green, duplicate green and stale blue in order. On recovery both the legacy acknowledgment map and JSON metadata agreed through message 4 after initial acknowledgment through 1. The standby Go Worker consumed the real queue with an empty namespace DLQ. The delayed cases kept just workflow child 2 at version 1 while the other five caches and Cassandra reached version 4. Propagation hit its short deadline and the pending wait completed after release.

Every job checked the exact promoted workflow and run ID on a versioned green poll, then checked a terminated row with a close timestamp in the standby PostgreSQL `executions_visibility` table. The Go → Rust delayed run was `01a2b250-84f2-7b55-8a85-5e0978d7a29d` and Rust → Go was `01a2b250-24ee-728e-b638-e07c3f01a8b2`. These are two Temporal clusters using one Cassandra node with replication factor one. The outage stops the standby namespace consumer. Cassandra node loss, multi-DC replication and Rust History or Worker on Cassandra are outside this evidence.

## Global Matching during loss and return of a Cassandra replica

Dispatch `namespace-smoke.yml` with `global_restore=true matching_rf3=true` on disposable GitHub Actions runners. Each job uses the three-node ring from `08e23123f`, one DC, two independent RF3 primary keyspaces and PostgreSQL visibility. Only Matching changes language. Go Frontend, History and Worker remain pinned at `6f1263af4e13f70502187053004d4680d582e043`. The default discovery settings are sufficient for this routable ring.

After blue reaches both clusters, the fixture takes db3 down and waits for two live nodes and one down. It stops the standby Go Worker, verifies queued green, duplicate green and stale blue publications, then restarts consumption with db3 still down. It checks both acknowledgment encodings, standby propagation, promotion, a green versioned poll for the exact run and the corresponding closed visibility row. It restarts the same db3 and waits for three live nodes. The original acknowledgment and both Cassandra dead-letter queues are read at ALL. The promoted cluster publishes revision 5 back to the original cluster. Its queue has independent message IDs. The comparison checks the reverse acknowledgment, full user data and local row versions at ALL, six loaded partitions per cluster, admin DLQs and a second dispatch and visibility row on the promoted cluster.

Run `51948033971` at `74594874d` passed Rust → Rust. Each Go-containing pair reported `FailedPrecondition` on an unloaded Go Activity partition 0 after rejoin, even though the reverse acknowledgment had arrived. Before revision 5 the fixture now loads any cold partitions and verifies the previous green snapshot against both primary stores. The revision 5 checks still require `OnlyIfLoaded` on every partition. This tests propagation to loaded caches without assuming that idle partitions survive the ring restart.

ALL reads can reconcile replica differences through read repair. They establish a reconciled snapshot and do not measure independent convergence before those reads. This covers a single replica outage with quorum available. It does not cover loss of quorum, multi-DC repair, or replacement of a lost data volume.

Run `51949455869` stopped at compilation on a stray character in the preflight comment. Corrected commit `4aad40844967ec2c212e1074095c295a3c5070fe` passed all four jobs on attempt 1 of `51949660609`. Every job recorded acknowledgments through 1 then 4, retained 4 at ALL after rejoin, found both DLQs empty, and acknowledged message 0 on the reverse queue. Both clusters returned revision 5 on disk and in all six caches.

| Matching pair | Job | Terminated run while db3 down | Terminated run after return |
| --- | --- | --- | --- |
| Go → Go | 160618502416 | `01a2b269-b376-7814-97b0-9ad01fac5504` | `01a2b269-ec16-7553-8730-f7ba126441d3` |
| Go → Rust | 160618502770 | `01a2b268-fd2f-7e62-9bf8-b9a0da8d9168` | `01a2b269-3447-7c32-8ecf-dd63eabe0340` |
| Rust → Go | 160618502830 | `01a2b269-7b56-7b6f-a6f6-204b29451302` | `01a2b269-ba8c-7b9c-88de-ed69d1abd274` |
| Rust → Rust | 160618502680 | `01a2b26a-1f8e-7151-89a2-2e524f49b4d9` | `01a2b26a-6298-7291-b6f8-b1734e7d816a` |

## Destination quorum loss with a live replication consumer

Run `51951066928` passed 4/4 on attempt 1 at `d788228e283c446cf609fa2f3aa2802fe0b2c0bc`. The Go and Rust production trees match `e5abe9821`. Dispatch `namespace-smoke.yml` with `global_restore=true matching_rf3=true matching_quorum=true` on disposable Actions runners. The source uses a separate RF1 Cassandra container at `172.29.48.14` so it retains publication and acknowledgment access. Only the destination uses the three-node RF3 cluster. Both use PostgreSQL visibility. Frontend, History and both live Workers are pinned Go.

After blue reached all caches and both primary stores, the fixture paused destination db2 and db3. It decoded green, duplicate green and stale blue from the source queue in order. Every destination LOCAL_QUORUM read timed out and the standby Worker logged a failure for the specific queue. Both legacy and JSON source acknowledgments still read 1 with high watermark 4. Only then did the fixture resume both nodes. The first matching root and ALL disk snapshot was blue version 1 in every job. The fixture issued no compensating update. The Worker recovered through 4, green matched the full persisted protobuf and local version on each side and all twelve loaded caches, and both persisted and admin DLQs were empty. After promotion the green poll returned the exact workflow and run, followed by a terminated PostgreSQL visibility row.

| Matching pair | Job | Worker log artifact | First delivery error | Dispatched run |
| --- | --- | --- | --- | --- |
| Go → Go | 160622889917 | 17913313591 | UpdateTaskQueueUserData deadline | `01a2b27a-ba39-7686-b71d-d6cf99154acd` |
| Go → Rust | 160622889905 | 17913073649 | context deadline | `01a2b27a-768e-779b-8121-7d6459d5157e` |
| Rust → Go | 160622889916 | 17913952255 | UpdateTaskQueueUserData timed out after one response | `01a2b27b-7313-788f-8b42-7a8c6b641d7d` |
| Rust → Rust | 160622889684 | 17914055568 | context deadline | `01a2b279-7702-7c53-a90d-c69af0e3b543` |

A deadline alone leaves the write outcome unknown. The first consistent readback distinguishes the observed old and new states. A green readback could include an automatic retry, and ALL can repair replicas. These runs establish eventual convergence and retention of the newest routing update, without attributing an individual mutation to a specific attempt. The acknowledgment is sampled during the outage and after recovery. This covers a temporary destination pause with intact volumes, not a prolonged outage beyond the Worker retry budget, source quorum loss or a namespace lookup fault.
