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

That first trial covered only fresh single-branch imports.

## Existing executions and conflicts

Actions `52044765166` passed Go→Go, Go→Rust, Rust→Go and Rust→Rust at
`82fcadfd830baca417a3ece8ded3e64f760f3fc7` on `t3/codex-history-import-existing`.

Pinned Go control `52043180045` established the behavior for a closed run
with a shared prefix through event 2 at version 1. The follow-up uses the
same `TestHistoryImport` overlay and disposable PostgreSQL topology. Only
History changes; each swap starts a new process, even for same-language pairs.

- An existing-run stage returns `ExistsInDB`, the original DB record version
  and history size. A duplicate returns a token with `events_applied=false`.
  A gap at event 4 returns `Aborted` with `Resend events due to out of order
  delivery`. Neither changes the execution or inserts another node.
- New branches replay the shared prefix and persist only the new terminal
  node. The execution record version, next ID, last write version and hashes
  of both execution blobs stay unchanged until commit on the replacement.
- Import terminal versions 21, 11, 31 in order. Equal tips skip the write;
  losing tips add a history to the database snapshot without switching;
  winning tips refresh tasks and replace the current snapshot. A winner
  requires the same base record version, prior histories and current run.
- Restart again after each commit. Check V1 default selection and explicitly
  read every earlier version, comparing the decoded terminal event with the
  source except for its version. SQL `(record version, next ID, last write)`
  progresses `(3,4,21)`, `(4,4,21)`, `(5,4,31)` with five nodes at the end.
  Replay version 11 after 31 wins to exercise duplicate lookup off current.

Limits: no competing run IDs, concurrent stale-writer recovery, open-run
dispatch, divergent continuation tokens, arbitrary CHASM trees, mixed-version
batches or other persistence backends. Rust propagates set-write failures;
pinned Go logs them in the losing-branch path. No failure injection here.
