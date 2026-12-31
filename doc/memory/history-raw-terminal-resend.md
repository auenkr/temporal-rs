# Replication progress after an early RawHistoryV2 terminal page

Starting at b7093564e, the raw reader could end successfully when a suffix
was missing. The stream consumer still owes the complete exclusive gap.
Pinned Go 6f1263af4e13f70502187053004d4680d582e043 fetches the raw pages in
`service/history/replication/eventhandler/remote_history_paginated_fetcher.go`.
`ExecutableHistoryTask.HandleErr` retries Execute after successful resend.
The outstanding gap can therefore trigger another resend. Rust checks the
next expected event against the exclusive end in `apply_stream_history`
before retrying the task. The server stream propagates apply errors before
advertising the batch watermark. No runtime change was indicated.

`history-raw-terminal.yml` calls the isolated `raw-terminal` pair. A Go
source emits workflow events 1–5 and a retry successor. The forward relay
omits event 3 from delivery and records the task starting at 4 on shard 1.
For the first (2,4) fetch it verifies the real event then empties batches,
node IDs and continuation, retaining the version history. Before releasing
the retry, query standby History directly and require next event 3 and a
version tip of 2. Watch inclusive and high-priority watermarks across stream
reconnects. Any observed advance past the blocked task before release fails
the check. Require a later covering acknowledgement and the existing full
predecessor and successor comparison, including duplicate delivery.

[Actions 53049230318](https://github.com/auenkr/temporal-rs/actions/runs/53049230318)
passed at ff447fe6b. Both receivers made two fetches. Go blocked at 1048620
and recovered to 1048629. Rust blocked at 1048596 and recovered to 1048606.
The earlier workflow startup failed before jobs ran because the reusable
workflow needed actions read permission. The push trigger was removed.

This simulates one missing suffix at the RPC boundary. It checks observed
wire acknowledgements and standby state before release, not a durable
checkpoint during a crash, permanent loss or DLQ exhaustion. The separate
physical deletion eval covers storage. Branch identity checks are unchanged.

## Durable reader across two standby crashes

[Focused Actions 53050358031](https://github.com/auenkr/temporal-rs/actions/runs/53050358031)
passed at `0b79a7067` from `779ed5ce1`. The manual workflow defaults to the
restart fixture. Clear the restart option for the original uninterrupted pair.

Hold the retry RPC on each owner after confirming next event 3 and version
tip 2. Read the Go source's PostgreSQL shard 1 replication queue reader
`2<<32|1` via `pollCheckpoint`. Require a positive nondecreasing inclusive
minimum no higher than the blocked task. Kill only the isolated standby
History process, verify executable and PID replacement, and require the
old RPC to cancel. Only the third owner receives event 3. The source and
relay stay up, so acknowledgement observation covers reconnects.

- Go → Go → Go kept 1048593 across all three samples for task 1048647.
  The recovered wire acknowledgement and persisted reader reached 1048656.
- Rust → Go → Rust kept 1048576 across all three samples for task 1048597.
  The recovered wire acknowledgement and persisted reader reached 1048606.

Both lanes made four fetches including the initial empty response. No
observed acknowledgement covered the blocked task before release. Both
verified predecessor and successor histories, mutable state and duplicate
replay. This samples the durable source reader at each receiver boundary
and after recovery. It does not restart the source or simulate permanent
loss. The fixture shortens shard write intervals on disposable Actions
PostgreSQL. No service or branch-validation change was needed.
