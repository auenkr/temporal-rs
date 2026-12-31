# Offline pre-cutover replication reader check

Use `evals reader-readiness < snapshot.json` on an existing export. The
command reads stdin, writes a JSON array to stdout and exits nonzero on
invalid input or any status other than `caught-up`. It takes no address,
opens no database or RPC connection, and cannot repair or advance a reader.

## Snapshot contract

Use one consistent snapshot of the source shards and an independently
recorded cutover boundary per source shard. This example intentionally
omits all rows to demonstrate the fail-closed case.

```json
{
  "SourceShards": 2,
  "DestinationShards": 4,
  "DestinationCluster": 2,
  "RequiredNext": [1048601, 1048631],
  "Rows": []
}
```

- Counts must be positive, at most 65536, and one must divide the other.
  DestinationCluster is the positive destination initial failover version.
  Use the actual topology and cluster identity for this direction.
- RequiredNext is ordered by source shard IDs 1 through N. To include task
  T require T + 1. Never derive a cutover target from the reader being
  checked. Missing or nonpositive targets fail validation.
- Supply one row per source shard. Each row has integer `Shard` and `Range`
  from the shards table and `Hex` containing the hex-encoded protobuf
  ShardInfo data. Shard and range must agree with the payload. Duplicate,
  corrupt and unexpected rows fail validation. Keep raw exports private.
- The checker uses Go MapShardID and replication queue category 3. For
  each mapped pair it checks reader ID (destination cluster shifted left
  32 bits) plus destination shard. In this example shard 1 needs readers
  for 1 and 3, shard 2 for 2 and 4. A sibling cannot substitute for either.
- A missing row yields `missing-shard`. An absent queue or destination key
  yields `missing-reader`. Ignore the numeric Next placeholder in either
  case. Unsupported scopes or inconsistent lane minima yield `invalid-reader`.
  Single-stack and canonical three-scope universal immediate readers use
  the overall inclusive minimum. Below cutoff is `behind`, equality or
  greater is `caught-up`. No isolated-lane readiness is inferred.

## Evidence and limits

[Run 53004634657](https://github.com/auenkr/temporal-rs/actions/runs/53004634657)
at 1a2a0b69e used `history-tiered-ack.yml` with only `reader_readiness=true`.
Fresh Actions PostgreSQL stores and normal cluster connection supplied
the fixture. The probe used one read-only transaction per observation.
No workflow was submitted. Both pinned Go and Rust sources showed four
missing readers before connection, then next positions 1048576, 1048576,
1048576 and 1048587. The fixture floor of 1 checks establishment only.
Rechecking identical bytes with shard 4 set to 1048588 failed only that
shard. Offline controls covered equality, a missing mapped sibling, a
different cluster, missing shard and cutoff, inconsistent tiered progress
and predicate groups. Unequal topology was exercised offline only.

This verifies durable coverage of supplied boundaries. It cannot certify
snapshot freshness, continuity before reader creation, actual destination
history, or writes after capture. A cold sender may start at the shard
end when the reader is absent. Reconcile earlier history separately and
repeat for each destination. See [failback epochs](m3-failback-epoch.md)
and [tiered scope semantics](history-tiered-replication-ack.md).
