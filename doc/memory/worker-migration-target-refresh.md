# Live migration target cache refresh

[Actions 52281297679, job 161681984660](https://github.com/auenkr/temporal-rs/actions/runs/52281297679/job/161681984660)
passed at 410f83a76dea5853134cabec2d03db0c637b3b5e on 1c9f79945 with
Go 6f1263af4e13f70502187053004d4680d582e043.
[Artifact 18044328049](https://github.com/auenkr/temporal-rs/actions/runs/52281297679/artifacts/18044328049)
retains the protobuf histories, executor log, overlay and formatting patch.
The follow-up commit retains the runner's Go formatting.

The control now runs pinned cluster.NewMetadata and its refresh loop with a
single-page ListClusterMetadata adapter reading the same disposable PostgreSQL
rows as the Rust service. Both sharded activity pollers stay live throughout.
Rust Worker PID 32594 served all eight phases. Each owner received one strict
dispatch per phase after allowing three seconds for the one-second refresh
interval. Stored histories check the queue, exact request, owner, attempt,
linked terminal event, response or exact non-retryable failure.

| Transition | Pinned Go and Rust |
| --- | --- |
| Initially absent | TargetClusterNotRegistered |
| Insert disabled target at version 1 | 16 shards |
| Add disabled marker atomically with target version 2 | Marker returns 8 shards |
| Version 2 changes only the target shard count to 64 | Target still returns 16 |
| Version 3 changes a tag | 64 shards |
| Version 4 changes tag and sets count to zero | InvalidTargetShardCount |
| Delete version 4 | TargetClusterNotRegistered |
| Reinsert at version 1 with a fresh cluster ID | 128 shards |

The marker proves both refreshers observed the transaction. Go's
refreshClusterMetadata and Rust's has_same_settings omit shard count from
the settings comparison. A version bump alone therefore leaves the prior
count cached. Changing a compared field causes both to reload the whole
record. No runtime correction was needed.

All 16 refresh histories and 44 prior checks passed. These are disabled,
addressless fixtures with replication off. No remote calls or production
activation were exercised. This run does not establish refresh latency at
the default cadence, multi-page behavior or persistence outage handling.
