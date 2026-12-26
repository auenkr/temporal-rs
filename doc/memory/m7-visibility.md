# SQL visibility cursors

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` decodes `VisibilityPageToken`
with `encoding/json` (case-insensitive field matching). Rust previously treated
lower camel case keys as unknown, silently defaulting the sort tuple and query
clock. Accept `closeTime`, `startTime`, `runId`/`runID`, and `queryTime` on input;
continue emitting canonical Go keys. Arbitrary mixed casing is not covered.

`TestRustVisibilityCamelCursor` uses Go-written pairs with identical timestamps,
page size one and both open and closed executions. Compare every row, the
canonical continuation including QueryTime, and the empty terminal page through
the Persistence workflow on PostgreSQL, MySQL and SQLite.
