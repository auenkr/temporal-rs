# SQL connection metrics and scanner retention integration

Candidate a7293b64c21c559a3bf7453d45c02c604da72ac6 on
wip/dec30-sql-retention-c1bb29aa5 starts at c1bb29aa5, the documentation
commit above main 16d4bae86 at integration time. The SQL range
4dcb04644..1fea152df and scanner range a16b5b637..ebab89c0e have no
overlapping paths. All 11 starting files matched their source bases and
the applied files matched their respective tips. No merge resolution was
needed. Shared cache actions, full CI and the evals matrix are unchanged.

## Scope of the earlier focused comparisons

- [SQL pool metrics](sql-pool-metrics.md) records the isolated restart
  comparison [52734547119](https://github.com/auenkr/temporal-rs/actions/runs/52734547119).
  All twelve Rust service/plugin pairs opened new main connections after
  restart. The Rust-only counter counts successful physical opens including
  initial growth. It cannot diagnose failed attempts or establish visibility
  recovery without traffic. The reconnect_only selector defaults to false,
  retaining all four plugins in the ordinary comparison.
- [Scanner retention](worker-execution-retention-proposals.md) records
  [52735768874](https://github.com/auenkr/temporal-rs/actions/runs/52735768874).
  Missing, transient and extended policies matched all 12 ordered Go rows.
  Each recovery restored one proposal and all 17 snapshot rows stayed
  unchanged. The workflow retains its read-only scope and checks both
  lookup errors and per-shard quotas sharing the host budget. No deletion
  path or automatic scanner startup was added.

## Combined Actions verification

The CI workflow API listed zero runs at this SHA before a single full=true
dispatch of [52757465333](https://github.com/auenkr/temporal-rs/actions/runs/52757465333).
The two standalone workflows above are separate from this full CI run.

**Failed on attempt 1**, 13:14:06–13:36:50 UTC on 2026-12-30 (22m44s).
No rerun. Workspace checks passed including five Rust SQL pool tests,
independent_shards_share_host_budget, retention_lookup_errors and the
9,893-message protobuf comparison. Go TestPoolMetrics and TestStoreNames
explicitly skipped in this environment. Both builds and seven comparison
lanes passed. The final verifier accepted 22 of 23 result files, covering
15 of 16 distinct service combinations. Only affected was skipped by the
full selector (163289448882).

## Isolated Rust Worker failure

[Baseline artifact 18245006521](https://github.com/auenkr/temporal-rs/actions/runs/52757465333/artifacts/18245006521)
has a passing all-Go control and a worker_baseline.json with 21 of 22
scenarios passing. Frontend, History and Matching were Go. In queue_executors
six iterations completed before speculative timeout reported
`WorkflowTaskTimedOut events: got 0, want 1`. The final speculative queue
in worker_baseline-logs/01-matching-go.log identifies workflow
72ce9e84-f5a3-4671-be03-e94ac9fdd734, run 01a2c726-ca75-7c90-a874-f6ebfd948578
in 02-history-go.log. Its in-memory StartToClose WorkflowTaskTimeout task
1050786, event 5, was due at 13:32:19.963805137 UTC. At 13:32:23.131
Go History logged context deadline exceeded for the workflow update and
the memory-scheduled-queue-processor logged the failed timeout task.
Other shards logged transaction deadlines in the same interval.
At 13:32:23.194 the harness logged the expected stale task and pending
update NotFound responses, before the event count assertion. The retained
logs do not establish why persistence timed out or whether either change
contributed. Keep the event count assertion intact. The candidate has no
green combined verification.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163289446805 | 590 | none |
| Build Rust | 163289447148 | 654 | 18245380016 |
| Build Go | 163289447311 | 117 | 18242979078 |
| rust_frontend_matching | 163296664457 | 546 | 18245517305 |
| rust_matching | 163296664469 | 580 | 18243394970 |
| rust_frontend | 163296664487 | 590 | 18245955202 |
| baseline (failed) | 163296664583 | 375 | 18245006521 |
| rust_history_matching | 163296664618 | 543 | 18245028586 |
| rust_history | 163296664645 | 568 | 18244722640 |
| rust_frontend_history | 163296664716 | 569 | 18244094059 |
| rust_together | 163296664741 | 523 | 18245415998 |
| All combinations passed (failed) | 163302278990 | 7 | none |
