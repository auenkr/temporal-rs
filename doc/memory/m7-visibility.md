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
and datetime + keyword prefix predicates. Malformed token error text is not tested.
