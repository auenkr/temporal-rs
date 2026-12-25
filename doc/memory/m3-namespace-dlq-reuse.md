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
