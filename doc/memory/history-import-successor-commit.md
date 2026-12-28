# Same replacement appends and commits an interrupted import

[Actions 52192743235](https://github.com/auenkr/temporal-rs/actions/runs/52192743235)
passed both directions at `95d0772b85df2ad7bd4459cae6e5c94b6786cc16`.
On the integrated import base take `7200f5076` (overlay) then `95d0772b8`
(focused workflow). `IMPORT_SUCCESSOR_COMMIT=true` is exclusive of the
earlier modes. The main import workflow and its gates are unchanged.

| Stage → resume/append/commit → cold read | Job | Artifact |
|---|---|---|
| Go 27249 → Rust 27446 → Go 27594 | 161396068458 | 18009126995 |
| Rust 28285 → Go 28478 → Rust 28626 | 161396068884 | 18009377581 |

Both `successor.log` traces target History at `127.0.0.1:7234`. After
staging two batches and killing History, the replacement accepted the
prefix token, ignored the duplicate (next 4, SQL `0|2`), rejected the gap
with typed Aborted and appended both remaining batches (next 6, `0|4`).
The same PID committed its returned token directly, with no intermediate
replay or swap. Commit returned no token and `EventsApplied=false`.
After killing the successor the original implementation read all four
original blobs at `[1 3 4 5]`; PostgreSQL stayed at `1|4` across restart.

Unlike the old interrupted case, the original implementation does not
commit. Unlike handler-crash recovery, the successor does not inherit
an already fully staged import after a failed commit. This is an
acknowledged append and commit, not lost-response or concurrent replay.
No runtime delta or strict inventory change.

The manual M2 workflow also retains the integrated malformed-batch
rejections and staged digest checks before the successor appends. It
returns after the cold read, leaving the concurrent overlap cases in
their existing workflow. The source run predates this integration.
