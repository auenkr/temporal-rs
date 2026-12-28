# Cross-implementation interrupted multi-batch import is already covered

No new producer needed. [Integrated run 52189393741](https://github.com/auenkr/temporal-rs/actions/runs/52189393741)
attempt 1 at `3f9c19b592d04f2d5e8aa9cb4b4a4fc3b4b2edc9` ran the
`INTERRUPTED_IMPORT=true` overlay on PostgreSQL. The job console between
the lost-response and interrupted cold markers records the following
History PIDs at `127.0.0.1:7234` on 2026-12-27 UTC:

| Job | Stage → resume → replay/commit | Target run | Cold marker |
|---|---|---|---|
| 161385280277 | Go 29488 → Rust 29693 → Go 29861 | `98eebf02-cf49-4930-b9ec-68bda1b58471` | 23:49:32 |
| 161385280609 | Rust 28464 → Go 28665 → Rust 28814 | `26c190d5-1e3a-4ea3-92f1-257a0084c688` | 23:57:38 |

`evals/history-import/testdata/import_test.go:182` stages nodes 1 and 3
in one call, keeps the response token and kills History. At line 399 the
replacement replays node 3 without applying it (next 4, SQL `0|2`), then
rejects node 5 with Aborted and typed retry range `(3,1)` to `(5,1)`.
Using the duplicate response token, the replacement applies nodes 4 and 5
together (next 6, SQL `0|4`). This proves forward progress, not just token
acceptance. After another kill the original implementation replays both
without new nodes and commits once (`1|4`). A fresh second implementation
reads exactly `[1 3 4 5]` and all four original blobs. Same-implementation
controls 161385280580 and 161385280549 passed in the same matrix.

This case resumes on the successor but commits after swapping back. The
separate handler-crash case commits on the successor after rollback; it
is not the same sequence. The structured two-call full-import capture is
not the interrupted trace. See `history-import.md` for the prior failing
baseline and fix `25336cd77`. No new strict coverage or runtime change.
