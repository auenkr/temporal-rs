# SQL visibility cursor timestamps

The SQL list continuation is JSON with CloseTime, StartTime, RunID and QueryTime. Both servers write UTC,
and row times have microseconds, so the tokens they hand out do not depend on most of what follows. A
client can send any other text that Go accepts. `sql/cursor_time.rs` treats it as Go does.

## Decoding

Go 1.27 runs `encoding/json` on jsonv2. The string is unescaped, then `time.Time` parses it.

- A comma before the fraction, a one digit hour, and offsets of 24 hours or 60 minutes are accepted.
  Space separators, leap seconds and a missing zone are not. `chrono` disagrees on most of these.
- The error is the text of `time.ParseError`. For another JSON type it is
  `json: cannot unmarshal number into Go struct field .runID of type string`: no struct name before the
  dot, because Go decodes into a pointer to a pointer, and the key as the client wrote it.
- Go reads on after such a value and reports the first one, but a later syntax error replaces it.

## Binding

Go does not normalize the times of a token, unlike those of a row. Each driver sends them differently:

| Driver | Sent | Effect |
| --- | --- | --- |
| `lib/pq` | text with the offset | `timestamp` ignores the offset, rounds to microseconds, rejects 16 hours or more |
| `pgx` | binary, the clock reading in microseconds | drops any offset, truncates |
| `go-sql-driver/mysql` | text in UTC, up to nine digits | same instant; the server rounds; the zero time is `0000-00-00` |
| `modernc.org/sqlite` | text with the offset, up to nine digits | compared as text |

So the same instant with another offset can select another page on PostgreSQL and SQLite. Rust keeps the
clock reading and the offset (`CursorTime`) for that. `Driver` selects the row of the table: `lib/pq` for
the plugin `postgres12`, `pgx` for `postgres12_pgx`. QueryTime is converted to UTC in both.

## Comparison

`TestRustVisibilityCamelCursor` in `evals/history/testdata/persistence` runs on all three databases in the
Persistence workflow and is required by `evals/scripts/compare-persistence.sh`. It covers the rejected
tokens with their exact text, eighteen spellings of the times after each of ten rows, and admin listing
of two namespaces with one cursor. On PostgreSQL all of it runs once per plugin, and `postgres12_pgx` also
runs `visibilityQueries` over rows whose times had nanoseconds.

## Evidence

- Actions 52585908793 at 53a157412: the Persistence suites on SQLite, MySQL and PostgreSQL, and Worker
  compatibility. Each database passed 36 rejected tokens, 480 changed cursors and 12 admin listings.
- Actions 52586518762 at acfb7f247 (the same code after rustfmt): checks and all eval combinations.
- Of 30 cursors with the same instant at `+05:30`, 26 select another page on PostgreSQL and SQLite and none
  on MySQL. 500 extra nanoseconds move every cursor on MySQL and none on PostgreSQL, where 501 do.
- MySQL 8 accepts `0000-00-00` as an argument here. It fails for years before 1, in the driver.
- 52581767293 passed for the first version, b87b54bf0. 52581767271 failed only in `check`, for formatting
  and a clippy error of `nexus_cancel.rs` on main. The branch has 80e1864a9 for that.

### pgx

- Actions 52594533922 at ed40d9023, the comparison without the fix: `postgres12` passed, `postgres12_pgx`
  failed for 201 of 540 cursors. Rust, still binding like `lib/pq`, moved with 501 and 999 extra
  nanoseconds where Go did not (30 each), did not move with -1, -499 and -500 where Go did (17 each), and
  failed for `+16:00`, `+23:60` and `-24:00` where Go did not (30 each). Nothing else differed.
- Actions 52596876656 at 441a05575, with the fix: the Persistence suites on all three databases and Worker
  compatibility passed. Both plugins matched Go for all 540 cursors, `postgres12_pgx` also for 160 queries,
  and the pages Go selected with `postgres12` were counted the same as before the fix.
- Actions 52596876646 at 441a05575: checks and all eval combinations passed.

## Limits

- Errors of the database have the text of the driver. Only their status code is compared.
- `pgx` is compared in its default mode. With `default_query_exec_mode` `exec` or `simple_protocol` it
  sends text instead; Rust rejects that attribute.
- The stores of both plugins are called `postgres12`, so the name does not tell the driver. See
  [sql-store-names.md](sql-store-names.md).
- RunID with invalid UTF-8 or a lone surrogate is an error in Rust. Go replaces it with U+FFFD.
- A QueryTime that is outside the years 0 to 9999 in UTC is not covered.

## QueryTime crossing a year boundary in UTC

A valid offset timestamp can normalize to year -1 or 10000. Pinned Go
accepts it on input, then fails JSON serialization only when the page is
full, including an exactly full last page. A short page succeeds because
there is no continuation to encode. Rust previously emitted a signed year
that neither implementation could parse on the next request. PageToken
serialization now returns a Result and the list store propagates the error.
Keep this check out of parsing and SQL parameter construction.

Dispatch Persistence with only visibility_cursor_year enabled. The overlay
TestRustVisibilityCursorYear starts from each store's first row among ten
Go and Rust writes with tied timestamps. It changes only QueryTime, tries
both UTC year limits and both overflow directions, and compares page sizes
3, 9 and 10 with nine rows remaining. Valid continuations cross stores and
are checked byte for byte against the same ordered result set.

[Run 52935331883](https://github.com/auenkr/temporal-rs/actions/runs/52935331883)
showed the pinned Go error has no additional Time.MarshalJSON prefix.
[Run 52935925322](https://github.com/auenkr/temporal-rs/actions/runs/52935925322)
passed the corrected comparison on PostgreSQL (default plugin), MySQL and
SQLite at 4a7052b86. No schema change is needed.

### pgx year limits and tied sort keys

[Focused run 52936900902](https://github.com/auenkr/temporal-rs/actions/runs/52936900902)
passed TestRustVisibilityCursorYearPGX at 5486d2e48. Dispatch Persistence
with only visibility_cursor_pgx enabled. The test explicitly selects
postgres12_pgx for both stores. It repeats the UTC overflow, exact error,
short page and valid continuation comparisons described above.

Five pairs of rows have equal start and close keys, including open rows.
Within each pair the run IDs ascend. Starting with Go and then with Rust,
the test alternates readers after each page for sizes 1 and 3. All four
walks matched the ten unique rows of the unpaginated Go reference. Size 1
ended with an empty page and size 3 with one row. No SQL change was needed.

### NULL close times tied with real close times

A running row and a completed row can share both time keys. SQL coalesces
NULL to 9999-12-31T23:59:59Z for sorting and continuation, and that exact
instant is also a valid stored close time. The cursor alone cannot identify
open rows. Preserve NULL in returned metadata and evaluate CloseTime IS NULL
and IS NOT NULL on the stored column. At equal starts the ascending run ID
can interleave running and completed rows.

Dispatch Persistence with only visibility_close_tie enabled.
[Focused run 52937834601](https://github.com/auenkr/temporal-rs/actions/runs/52937834601)
passed TestRustVisibilityCloseTie on PostgreSQL with both lib/pq and pgx,
MySQL and SQLite at 4f2c6c232. Five tied rows alternate open and closed
states. A sixth row with the lowest run ID but an ordinary close time comes
last. Each configuration passed 18 traversals across three filters, sizes
1, 2 and 4, and both cursor handoff directions. The eval checks explicit
row order, close-time presence, cursor keys and terminal pages. No production
SQL or schema change was needed.
