# WaitCatchup replication status reads

Base e9ce82f8f. The existing catchup workflow scheduled WaitCatchup, but the
service fixture only returned scripted success or failure. The new Rust
Catchup provider takes WorkflowService and HistoryService clients. It always
describes the namespace, defaults an empty target to its active cluster,
and snapshots the target acknowledgement by shard once per attempt. Each
GetReplicationStatus request selects one cluster and sends namespace/API
caller headers. The loop polls once per second while lagging and heartbeats.

Pinned Go service/worker/migration/activities.go considers a returned shard
ready if it lacks a target acknowledgement, has reached the local maximum,
or has reached the frozen target acknowledgement. Missing catchup progress
is a non-retryable application failure even if another shard is lagging.
Keep checking the remaining shards after seeing lag.

## Comparison

[Actions 52303316753, job 161755334574](https://github.com/auenkr/temporal-rs/actions/runs/52303316753/job/161755334574)
passed at 3fbdf26be9b3945f542efbcd3a04b244cfe60e7a with Go
6f1263af4e13f70502187053004d4680d582e043.
[Artifact 18053584322](https://github.com/auenkr/temporal-rs/actions/runs/52303316753/artifacts/18053584322)
contains the call sequences in executor.log, eight lag histories and 60
regression histories. Runner formatting is retained in the follow-up.

The Go SDK control invokes the pinned WaitCatchup activity. Rust Worker
PID 33237 dispatches on the default queue under the isolated migration
feature and namespace gates. Both use the local Go Frontend. Only a
loopback port can be supplied for the isolated History reader. The checker
validates request sequence, caller, workflow and activity ownership, event
links, attempts, timeouts, lifecycle status and terminal outcome.

| Case | Observed for both owners |
| --- | --- |
| Explicit target | One snapshot and one poll satisfied all three readiness rules on different shards. |
| Default target | One active snapshot and 12 polls on attempt 1. Go took 11.014 s and Rust 11.034 s between first and last poll, exceeding the 10 s heartbeat timeout. |
| Missing progress | A lagging shard preceded missing shard 2. The exact Go message, empty error type and non-retryable flag matched. Both workflows failed. |
| Disabled replication | The first target read reached disposable Go History and returned Unavailable because global namespaces were disabled. Attempt 2 took a new snapshot and completed on controlled progress. |

All positive progress values were synthetic gRPC responses. No remote
cluster connection, live replication, handover or production activation
was exercised. The long poll checks survival on the first attempt rather
than individual heartbeat payloads. Cancellation, dedicated sharded
dispatch and multi-host History aggregation remain unverified here.
