# History import: new executions

Actions `52041688851`, code `3ebe9d459` on `t3/codex-history-v1-cursors`:
all four Go→Go, Go→Rust, Rust→Go, Rust→Rust jobs passed on disposable
PostgreSQL with Go Frontend, Matching and Worker. The preceding V1 cursor
trial is `52038428661` on `de49b08ab` (see `history-archival-filters.md`).

The `History import` workflow overlays `TestHistoryImport` onto the Go
harness, uses the same global-mode template for each peer, and checks the
direct History peer at `127.0.0.1:7234`. It exports a started then terminated
run, imports to new workflow and run IDs, and checks the following:

- Empty import without token: exact `InvalidArgument` and message.
- Stage one writes one history node but no execution. Restart History and
  pass the original token unchanged. Stage two leaves two nodes and still
  no execution. Both tokens decode as Go JSON with base64 protobuf state,
  DB record version 1, no existing execution, next event IDs 3 and 4.
- An empty batch list with token commits one execution and no extra nodes,
  with `events_applied=false` and no outgoing token. Restart back to the
  initial implementation and verify raw V1 node IDs and both blobs exactly.

`52039627351` exposed a cold-resume error: restoring the mutable state did
not populate the transaction's namespace lookup. Supply the resolved
namespace before applying events or refreshing tasks, including on resume.

This covers fresh single-branch imports, not merging into an existing run,
competing current executions, branch conflict resolution, or duplicate
commit recovery. Existing-run imports fail explicitly rather than replacing
mutable state. The proof does not exercise open-run dispatch, arbitrary
CHASM trees, mixed-version batches, or alternate persistence backends.
