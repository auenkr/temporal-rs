# Read-only sharded migration target lookup

Base e2600f5f6. The pinned shardedActivities.DescribeTargetCluster in Go reads
GetAllClusterInfo by exact name. It checks presence and a positive shard count
without consulting the connection flag. The Rust TargetCluster provider uses
the service's shared temporal_namespace::Metadata cache on each call and Go
string quoting for errors. It has no remote client or write dependency.
Only the isolated migration fixture binds this provider under the sharded
queue and routing workflow guards. Default startup is unchanged.

## Paired dispatch

[Actions 52277624336, job 161669697631](https://github.com/auenkr/temporal-rs/actions/runs/52277624336/job/161669697631)
passed TestMigrationPoll at 0d7f75fbc7b3611e2c406e82713a09a88c5a9d3d
against Go 6f1263af4e13f70502187053004d4680d582e043.
[Artifact 18043502019](https://github.com/auenkr/temporal-rs/actions/runs/52277624336/artifacts/18043502019)
contains the histories, execution log, overlay and runner formatting patches.
The evidence commit retains those formatting changes.

The tagged Go SDK control invokes the pinned activity with a GetAllClusterInfo
adapter over the fixture counts. Before service startup the Actions driver
seeds three disabled, addressless protobuf registrations in disposable
PostgreSQL. Rust Worker PID 33603 reads the resulting service cache. Go
Frontend, Matching and History serve both isolated namespaces. The checker
requires the sharded queue, exact method and request, owner, attempt 1,
linked terminal event, and exact response or application failure. Eager
execution is disabled and maximum attempts is one.

| Target | Both owners |
| --- | --- |
| Registered west, first and repeat | ShardCount 32 with local count 4 |
| Missing with embedded quote and newline, empty name | TargetClusterNotRegistered |
| Registered with 0 or -3 shards | InvalidTargetShardCount |

All eight failure histories matched the Go message and NonRetryable=true.
The 12 target histories passed alongside 16 metadata, 12 dedicated routing
and four catchup histories. This covers cached reads at startup. Live refresh,
remote registration, replication and production worker activation remain
outside this comparison.
