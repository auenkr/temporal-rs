# Matching namespace admission during Cassandra quorum loss

The first comparison (Actions 51946424706) used a different namespace per method. Go returned `Unavailable` from `GetTaskQueueData` for one and typed `NotFound` for the other. That did not establish a method-specific difference. In 51949026001 both Go calls returned typed `NotFound` while direct namespace ID reads failed with `LOCAL_QUORUM`. The second deployment failed during Go Frontend startup, before testing Rust.

Go `matching_engine.go` checks for a loaded partition first. To create a partition it looks up the namespace by ID before initializing queue user data. In `common/namespace/nsregistry/registry.go`, `getNamespaceByIDPersistence` returns `NamespaceNotFound` on a failed read, but only caches true missing rows. Go control 51950084745 showed the following for both `DescribeTaskQueue` (legacy workflow root) and `GetTaskQueueUserData` (non-waiting workflow root). A separate direct storage probe timed out on that run.

| State at outage | RPC result | After restoring quorum |
| --- | --- | --- |
| Already loaded queue | OK | OK |
| Cached namespace, fresh queue | Unavailable from queue data | OK |
| Cold namespace, fresh queue | NotFound with NamespaceNotFoundFailure and exact ID | OK |

The Cassandra adapter adds operation context to the driver error from the `namespaces_by_id` SELECT. Matching translates that specific `Unavailable` only on partition admission, alongside the existing interrupted rename marker. This uses a shared error message prefix because the persistence boundary carries a string. Keep generic storage errors, index mismatches, decoding failures, registry deadlines, and queue initialization failures distinct. Do not apply the translation inside the registry or insert negative cache entries. History needs real storage failures for retention decisions. The comparison does not cover SQL, a failure between the ID and name queries, or every RPC that loads a partition.

Run the Matching Cassandra quorum RPC workflow on a disposable Actions runner. It uses the pinned Go server first and then Rust Matching with Go peers. Each deployment gets its own RF3 keyspace and SQL visibility database. The interrupted rename control runs first. The outage trial primes two queues on one ID, leaves two more queues on that ID unseen, and uses another fresh ID for both cold calls. The fixture checks both index directions before and after stopping two nodes and requires a real failed quorum read during the outage. Only timed-out direct storage controls may retry. RPC outage observations are single calls. Recovery reuses the requests, checks unchanged process IDs and exercises a workflow and activity with the Go SDK.

Actions 51952704712 at `70e2920f4` passed both deployments, the rename control, focused partition engine tests and formatting. All four independent namespace reads returned `Unavailable` with `LOCAL_QUORUM` on the first attempt. All six outage outcomes matched per deployment and the same requests succeeded after recovery. The warm error text differs (Go reports `GetTaskQueueData` consistency failure, Rust reports a broken connection pool). Compare the status and absence of missing-namespace details there. Only the cold errors require identical text and typed ID.

On a shared runner three Cassandra JVMs sometimes missed the initial Paxos write deadline even after successful reads. The disposable ring sets write and CAS contention timeouts to eight seconds on startup. The direct outage probe disables peer discovery so dead peers cannot consume the probe deadline. Application clients retain discovery and the same RPC deadlines. This trial measures settled quorum loss, not in-flight writes.
