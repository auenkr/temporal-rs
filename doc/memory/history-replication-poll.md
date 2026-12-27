# History GetReplicationMessages — 2026-12-27

`t3/codex-history-replication-poll`, tested commit
`f76724355c25c90c1eb572bc307b7ed248167326`, includes M11's `0d6589ba2`
legacy DLQ fixture and shared HistoryReader. GitHub Actions `52041279416`
(job `160910356089`) passed formatting, builds and all four `evals.yml`
`scenario=history_handoff frontend=go history=rust matching=go worker=go
iterations=1` PostgreSQL runs. Trace flags stay off: `historyConn` verifies
the direct 127.0.0.1:7234 peer, and `history-baseline.py` checks service PID,
binary, listener and Go pin `6f1263af4e13f70502187053004d4680d582e043`.

The default all-Go and Rust-History-only pair returned exactly `Unavailable`
`The cluster has global namespace disabled. The operation is not supported.`
with and without tokens. The enabled pair uses `LEGACY_DLQ_CONFIG` and
`config/replication-poll.yaml` for one-task pages and immediate shard writes.
An empty request, unknown cluster and cursor ahead of the shard each returned
OK with no entries. A bad shard alongside a valid token did not hide the
valid result. Errors inside a shard are omissions, not RPC failures.

The fixture inserted HistoryV2 tasks 10 and 11 into `replication_tasks` for a
real completed workflow. Both owners returned 10, replayed 10, then returned
11 while acknowledging 10. Each page matched the stored first event batch,
identity, source ID, visibility and sync times, cursor and has-more flag.
The empty tail advanced to the shard watermark; `-1` did not overwrite the
acknowledgement. `GetReplicationStatus` reported task 10 and its timestamp.
PostgreSQL still contained both task IDs. Decoded shard info had a universal
reader scope `[11, MaxInt64)` for reader `4294967300` on Go and `4294967297`
on Rust (cluster 1 with independently assigned shards 4 and 1).

This is polling from the configured `active` cluster, not live cross-cluster
delivery. Non-HistoryV2 conversion is unsupported; M11 owns those converters.
The Rust poll reads the current shard watermark without Go's temporary cached
cap. No claim for racing watermark changes, divergent branches, duplicate
shard tokens, injected persistence failures or mixed task pages. The enabled
pair exercises immediate writes, not default throttled checkpoint timing.
