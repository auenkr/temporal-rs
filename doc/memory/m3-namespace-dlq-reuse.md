# Bounded namespace DLQ requests after Worker handoff

Actions 51820680106, job 160206659912, passed on 25dc6389 from ebb8d259.
This extends the storage experiments in [M8's notes](m8-namespace-replication.md#id-reuse-investigation)
with live Admin RPCs and sequential Worker replacement. The new probe runs in
`namespace-replication.yml` with `NAMESPACE_DLQ_DISPOSABLE=1` on the Actions
PostgreSQL service at `127.0.0.1:5432`. It deletes local namespace collisions
and resets DLQ metadata between rounds. Keep this confined to disposable
`global_active` and `global_standby` fixtures.

The Go Frontend listed the original three collisions. We saved the middle
`SourceTaskId` (1), emptied the DLQ via Rust merge and alternated the standby
Worker. Each new Worker wrote three distinct replacement namespaces at 0, 1
and 2. We freed the local conflicts and sent the saved inclusive bound to the
Frontend matching the incoming Worker, using a single page of capacity 10 for
merge. The Worker writes the collisions and the Frontend handles the admin RPC.

| Worker swap | Request | New rows 0 and 1 | Ack after RPC | Row 2 |
| --- | --- | --- | --- | --- |
| Go → Rust | purge | deleted unapplied | 1 | retained |
| Rust → Go | purge | deleted unapplied | 1 | retained |
| Go → Rust | merge | applied and deleted | -1 | retained |
| Rust → Go | merge | applied and deleted | 1 | retained |

Both Frontends listed only the third replacement after each request. SQL
confirmed identical payload bytes and encoding for row 2. Its namespace was
absent until a subsequent Rust merge applied it and drained the queue. The
probe checked the ack again before restoring the fixture's initial metadata.

An inclusive ID carries no generation. Both purges can destroy different
messages from those previously listed. Both merges act on the current rows.
Serialize administration and list again immediately before purging. A relist
cannot protect against concurrent replacement. Zero means unbounded, so do
not use it to target only row 0. Go's persisted ack can hide later refills.
Rust intentionally keeps its merge ack unchanged and deletes only unchanged
page entries. Advancing that ack to match Go would reproduce the hiding bug.
This test covers sequential swaps on PostgreSQL, not concurrent requests or
other stores. No schema, production guard or runtime changes were needed.

Worker components 51820680185 and CI 51820680101 also passed on 25dc6389.

## PostgreSQL and MySQL restart comparison

`worker/m3-dlq-mysql` combines 0e37fecd and 03777503. Actions 51831899562
at 008b8524 passed all four bounded cases per store. The workflow provisions
separate disposable active and standby stores and visibility databases with
Go's unmodified schemas. The probe requires the Actions opt-in and loopback
on 5432 for PostgreSQL or 33306 for MySQL before starting either cluster.

| Store | Reused IDs | Retained ID | Ack after Go merge or either purge | Ack after Rust merge |
| --- | --- | --- | --- | --- |
| PostgreSQL 17.5 | 0, 1 | 2 | 1 | -1 |
| MySQL 8.4 | 0, 5 | 6 | 5 | -1 |

Each round compared the retained payload and encoding, drained it, replaced
only the standby Worker with the opposite implementation, wrote one collision,
restarted that replacement and wrote another. Both Frontends saw both refills
after Rust merge. Both saw neither after Go merge or either purge, even after
another merge attempt. SQL retained both hidden rows. Resetting metadata in
the disposable fixture made them visible and a Rust merge applied both.
That reset is test cleanup, not automatic restart recovery or an operational
recommendation. The earlier purged replacements themselves remain lost.

Run 51828950355 saw PostgreSQL rows 0,1,2 instead of 0,1 after an immediate
restart. DLQ insertion precedes the source ack by a poll. Orderly swaps now
check the active queue's persisted standby ack through the sampled source
maximum. The separate crash test still deliberately restores the old cursor.
Run 51830197219 confirmed the PostgreSQL fix and exposed MySQL's initial
0,1,3 listing. In both Go's `sqlplugin/mysql/queue.go` and Rust's SQL
`queue.rs`, the inner query filters by queue type but the outer MySQL MAX
spans types. An empty DLQ starts at 0. After reverse user-data traffic the
source high watermark was 4, so the next DLQ ID was 5. The test predicts
that bound from the source and verifies a fresh Go listing before draining
and reusing it. No source rows are removed to manufacture contiguous IDs.

CI 51831899471 and Worker components 51831899476 passed on 008b8524.
Scanner 51828950271 passed on 401bf476. Only the namespace DLQ probe
changed between that checkpoint and 008b8524.
