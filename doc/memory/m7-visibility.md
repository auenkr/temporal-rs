# SQL visibility cursors

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` decodes `VisibilityPageToken`
with `encoding/json` (case-insensitive field matching). Rust previously treated
lower camel case keys as unknown, silently defaulting the sort tuple and query
clock. Decode in wire order, folding ASCII case and long s (`ſ`, the Unicode
simple-fold equivalent of S). Keep canonical Go keys on output. Duplicate
scalars overwrite earlier values; null leaves a value field alone but clears
the QueryTime pointer, causing the next request to sample the clock again.

`TestRustVisibilityCamelCursor` uses Go/Rust-written pairs with identical timestamps,
page size one and both open and closed executions. Compare every row, the
canonical continuation including QueryTime, and the empty terminal page through
the Persistence workflow on PostgreSQL, MySQL and SQLite. Assert counts as well
as pagination for keyword list + boolean, missing keyword + integer membership,
and datetime + keyword prefix predicates.

Go returns JSON decoding errors before executing the query. Compare gRPC status
and exact text for truncated input, invalid value and key starts, trailing data,
and non-object JSON roots. The interop adapter prefixes untyped Rust errors with
`Other: `; this is not part of the actual store error. On the Rust error path,
validate the whole JSON before reporting a type mismatch, since Go checks syntax
first. Base `6fab8aeb` excludes unrelated History work.

Follow-up from `385fdee3`: time fields use Go's RFC3339 parsing rules rather
than chrono's permissive leap seconds and space separator. The controls cover
invalid dates, missing zones, malformed components, and wrong JSON types for
RunID and each time field. Not exhaustive for malformed offsets or escapes.
PostgreSQL control run 51922562656 showed that wrong-type errors preserve the
input spelling (`.runId`, not `VisibilityPageToken.RunID`), with `time.Time`
as the target for all three timestamps, including the nullable QueryTime.

`visibility-east` and `visibility-west` map the same physical `Keyword01` to
different names. The control uses a real Go namespace mapper. Supply the name
as well as ID on list/count requests; the ID partitions rows, the name selects
the alias map. Compare cross-namespace rejection and returned payloads on all
pages. Unmapped custom fields are omitted from the public workflow info, so
do not use this view to reconstruct physical fields for archival.
