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
first. Invalid timestamps, field type errors and other JSON diagnostics are not
covered by these comparisons. Base `6fab8aeb` excludes unrelated History work.
