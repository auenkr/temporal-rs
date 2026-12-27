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
That initial Rust poll read the current shard watermark without Go's temporary cached
cap. No claim for racing watermark changes, divergent branches, duplicate
shard tokens, injected persistence failures or mixed task pages. The enabled
pair exercises immediate writes, not default throttled checkpoint timing.

## Live polling and shard reacquisition

`t3/codex-history-replication-live` at `e0e4d9cdc0ed688c58200afc9ffd9a0112131e4b`
passed Actions `52044497341` (`namespace-smoke.yml global_restore=true
history_case=replication_poll`). Run `52043421925` stopped at rustfmt before
the comparison; the follow-up applied its formatting diff. The new engine
caps the exclusive shard high watermark using replication notifications
between jittered sanity checks. A local-only start on shard 1 did not move
the cached cursor. The fixture sets a five-minute refresh with zero jitter,
one task per page, immediate shard writes and no transition history.

All-Go `160920792980` and Rust active History only `160920793415` each
blocked four native streams. The harness polled active History on 7234
while issuing two waves of six concurrent starts, then delivered HistoryV2
to Go standby History on 8234 via ReplicateEventsV2. Both peers returned
the identical first task on an unacknowledged retry in each wave. Normal
pages yielded 12 distinct workflows, no gaps or duplicates, empty tails,
and identical two-event histories on both clusters with redirection off.

PostgreSQL standby reader 8589934593 persisted next=1048629 in epoch 1 on
both sources. CloseShard and reacquisition preserved that cursor in epoch 2.
Final next was 2097199 on Go and 2097198 on Rust; each matched its own last
acknowledged task plus one. Task IDs are independently allocated, not
cross-run equality keys. This exercises harness-driven live delivery, not
native streaming or a process crash. It does not establish default write
throttling, refresh expiry, all possible interleavings or non-HistoryV2
conversion. Preserve M11's separate legacy_dlq selector and relay gate when
combining the workflow and global restore fixtures.
