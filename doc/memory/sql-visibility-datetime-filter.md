# Custom datetime filters and absent values

Pinned Go validates a Datetime literal in visibility/store/query/converter.go
with time.Parse(time.RFC3339Nano, v), then formats its UTC instant for SQL.
It accepts +24:00, -24:00, +23:60 and even +24:60. Rust previously decoded
a synthetic search attribute payload. That decoder preserves the original
offset in chrono FixedOffset, which cannot represent these values. Use the
existing visibility CursorTime parser for filter literals. It keeps offset
seconds separately until UTC conversion. Stored payload handling is unchanged.

[Focused run 52940429842](https://github.com/auenkr/temporal-rs/actions/runs/52940429842)
passed TestRustVisibilityDatetimeFilter at d8ce7e275 on PostgreSQL lib/pq
and pgx, MySQL and SQLite. Dispatch Persistence with only
visibility_datetime_filter enabled. The fixture uses milliseconds because
SQLite's generated Datetime01 column uses STRFTIME with %f.

Each driver checks list IDs and counts for nine filters over mixed Go and
Rust writes. The two rows missing Datetime01 stay out of inequality and
NOT BETWEEN results. An explicit IS NULL disjunction includes them. Invalid
+25:00 and -24:61 offsets still fail both list and count with Go's error
even when the other branch of OR matches missing rows. No schema change.
