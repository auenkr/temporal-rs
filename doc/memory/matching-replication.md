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
