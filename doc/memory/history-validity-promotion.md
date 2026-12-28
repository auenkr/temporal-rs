# Standalone retry pickup across promotion during replication lag

[Actions 52139322003](https://github.com/auenkr/temporal-rs/actions/runs/52139322003) passed at `97217438fad00912685bb2a32cbc8739ea2966d9`. Use `namespace-smoke.yml` with `global_restore=true`, `history_case=activity_failback_incremental`, `fixture=validity-promotion`. The wrapper is `history-validity-promotion.yml`. Go `6f1263af4e13f70502187053004d4680d582e043` owns the source. Only standby History changes. Both clusters have disposable Postgres databases.

| Promoted History | Job | Artifact |
| --- | --- | --- |
| Go | 161224289923 | 17988725092 |
| Rust | 161224289673 | 17988432404 |

The relay holds the real Go Matching retry transition (version 1, count 2, stamp 2) following eager attempt one. Source validity returns true. Standby validity returns Unavailable `stale state, please retry` before and after promotion to version 2. Both namespace descriptions and a missing workflow probe on the affected History shard establish ownership. The old owner rejects direct RecordActivityTaskStarted with a typed NamespaceNotActiveFailure and unchanged storage. The promoted owner rejects the same reference as stale with no write. After release and durable catch-up, validity returns true. The same request ID starts attempt two. Replaying it preserves the stored attempt, stamp, started stamp, exact component bytes, worker, request ID and start time. A competing ID returns FailedPrecondition `invalid transition from Started` with ObsoleteMatchingTaskFailure and unchanged CHASM rows and record version. Final validity is false. Each job checks five validity and five pickup calls.

In 52135901745 Rust checked the attempt stamp before execution freshness and rejected the delayed mutation as `standalone mutation gap or fork`. Subsequent reconnects reported `non-history replication task`, which obscured the first failure in the log tail. Inspect the full receiver artifact. Go replay preserved the start while the storage snapshot changed across replay and competition. Check logical identity around replay and isolate the competing write check. Run 52137330232 passed after sharing the lease freshness check, accepting the direct predecessor's mutation and aligning the Started rejection. Run 52138580407 proved that requiring the old version in namespace failover history blocks initial catch-up. Go's `maybeUpdateFailoverHistory` appends the new version. Final code checks the exact persisted base, same source version, next count, local promotion, no recorded intervening version, incoming lineage, current run and running state. New initial imports still require the current owner.

Apply `cfa862f1b..97217438f` plus this note over the earlier lag and source fixture changes. The promotion branch uses `efc6e4085` plus the source fixture only. Retain other combined dispatch and timer work when resolving context. No timer creation changes. The eval directly drives History using queued bytes. It covers sequential competing requests and a single delayed mutation. It does not establish automatic Matching redispatch, simultaneous worker races, multi-hop failover, timer behavior or stream recovery after a broken connection.

## Combined M2 verification

[Actions 52249838513](https://github.com/auenkr/temporal-rs/actions/runs/52249838513)
passed Go job 161578296384 and Rust job 161578296725 at `0d69783af`.
The combined receiver requires an incremental base equal to the stored tip
for the delayed path and retains existing fork and closed-run checks.
Timer creation and duplicate pickup handling were unchanged.

Each job logged five validity probes and five direct pickup calls. Both
returned Unavailable while held across promotion, accepted attempt two
after catch-up, preserved its exact start timestamp on replay and rejected
the competing request with FailedPrecondition “invalid transition from Started”.
Final validity was false. This covers one delayed mutation and sequential
requests. Automatic Matching redispatch and multi-hop failover remain outside
the comparison.
