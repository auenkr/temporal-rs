# Visibility write order and MySQL index versions

Pinned Go's mysql/visibility.go inserts a start into executions_visibility
with the task ID as _version. Its custom_search_attributes and
chasm_search_attributes inserts omit _version, so both start at the schema
default zero. Rust previously bound the task ID to all three rows. Rust now
binds zero on the two auxiliary start inserts. Close and upsert still use
the incoming task ID and a strict greater-than check on each table.
No schema change or backfill is involved.

A start at 30 followed by a close at 10 and upsert at 20 leaves the
workflow running with the original attributes. In MySQL the index first
matches the close's keyword and then the upsert's keyword. Get and List
return the original row even when the filter matches that other keyword.
This surprising behavior is visible in the Go-only control. A close at 40
brings the rows back together. PostgreSQL and SQLite use one row throughout.
Equal versions cannot replace a row, and a duplicate start at 50 does not
advance the version. A later upsert at 41 can therefore replace the close
at 40 and clear the close fields before a final close at 42.

Dispatch Persistence with only visibility_write_order enabled.
[Focused run 52942916068](https://github.com/auenkr/temporal-rs/actions/runs/52942916068)
passed TestRustVisibilityWriteOrder at d293a4302 on PostgreSQL lib/pq and
pgx, MySQL and SQLite. Each ran a Go-only control and both alternating
writer orders. After all ten individual writes both readers checked Get,
List and Count, including matching and superseded Keyword01 values. This
exercises the custom index directly. The CHASM table shares the binding
and Go insert convention but was not queried independently.
