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

## Independent MySQL CHASM index verification

[MySQL-only run 52943830272](https://github.com/auenkr/temporal-rs/actions/runs/52943830272)
passed TestRustMySQLChasmWriteOrder at 8572df470. Dispatch Persistence with
only mysql_chasm_write_order enabled. Go-only, Go-first and Rust-first
writers each performed nine writes. After each, the eval compared the main
JSON attribute and version with the generated TemporalKeyword01 and CHASM
version, then probed all nine possible labels via by_temporal_keyword_01.
The custom Keyword01 value was held constant and unrelated. This covers
SQL index results directly, without using the CHASM manager or alias mapper.

Start 30 left CHASM at 0. Upsert 10 made only the stale keyword match
while the main row retained the start value. Delayed start 5, equal close
10 and duplicate start 60 left that state unchanged. Upsert 40 replaced
both values and removed the stale match. Close 35 was ignored, close 50
updated both, and replayed start 30 did not reopen the row. All 243 index
probes matched the expected results. No further SQL change was needed.

## CHASM visibility manager routing on MySQL

[Focused run 52945050773](https://github.com/auenkr/temporal-rs/actions/runs/52945050773)
passed TestRustMySQLChasmManager at 86994a8a9. Dispatch Persistence with
only mysql_chasm_manager enabled. The interop bridge now explicitly routes
ListChasmExecutions and CountChasmExecutions to the Rust visibility manager.
Previously those methods were inherited from the embedded Go interface,
which is nil in allRust mode. The Go control opens a manager with a registered
test component. The Rust interop registry recognizes the same fingerprint
of visibilitytest.record and maps RecordLabel to TemporalKeyword01. This
fixture exercises real SQL managers with a test registry, without direct SQL
probes or production registry changes.

Go-only and both alternating writer orders each checked five candidate
labels after five writes. The 75 list and 75 count response comparisons
included an unrelated custom attribute and a same-keyword workflow outside
the requested division. Start 30 matched and projected start. Upsert 10
matched stale but projected start from the main record. Another upsert at
10 left that unchanged. Upsert 40 made both match and projection fresh,
and late upsert 35 did not change either. Both managers excluded the other
division. No further SQL or schema change was needed.
