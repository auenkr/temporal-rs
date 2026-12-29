# Archived visibility cursors across a Go overwrite gap

The [single-record probe](filestore-overwrite.md) found a successful empty
visibility response during Go's remove/create interval. The follow-up
[driver](../../evals/filestore-overwrite/cursor.py) uses ten run IDs from
the pinned Go visibility fixture. It checks the ordered census with each
reader before rewriting the third file. Each close timestamp is shared by
two runs, so the order also exercises the hashed run ID tie-breaker.

While Go writeFile is paused after removal, each reader requests page one
twice, once with size two and once with size three. The driver requires
matching Go and Rust IDs and byte-identical nonempty tokens at each size.
It checks the path is still absent, releases the writer, checks the empty
file at the second barrier, then waits for exit and verifies the original
bytes. Each saved token goes unchanged to both readers. Each traversal
checks exact ordered IDs and follows every continuation through a terminal
page. A separate scan starts with an empty token after publication.

The cursor is a position in descending close-time and hashed-run-ID order.
See [Go sortAndFilterFiles](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/archiver/filestore/visibility_archiver.go#L276-L296)
and [Rust query_visibility_page](../../rust/crates/temporal-common/src/archival.rs#L268-L319).
Neither cursor records which IDs were absent on earlier pages.

## Results and recovery

[Corrected job 162541015461](https://github.com/auenkr/temporal-rs/actions/runs/52535905124/job/162541015461)
at `9450a23d7824256b02f882e4405751eff4516e35` passed the original 32
boundary checks and all eight cursor traversals.
[Log artifact 18150457535](https://github.com/auenkr/temporal-rs/actions/runs/52535905124/artifacts/18150457535)
includes the hexadecimal tokens and has seven-day retention and SHA-256
`50ed5d043dda10e7250040311b9b2329a7f760df65c22d86c16b4648331b50d1`.

The baseline and both fresh scans returned these run IDs in order.

`run-9 run-8 run-7 run-6 run-4 run-5 run-3 run-2 run-1 run-0`

Go rewrote run-7. Go→Go, Go→Rust, Rust→Go and Rust→Rust all agreed.

| First page during removal | Saved boundary | Combined result after continuation |
| --- | --- | --- |
| run-9, run-8 | Before run-7 | All ten IDs |
| run-9, run-8, run-6 | Past run-7 at the same close time | Nine IDs, only run-7 missing |

Both paths ended with an empty terminal page and no error. Restoring
identical file bytes before continuation did not recover an ID behind
the cursor. For a complete census, restart without a token after writes
settle and reconcile the returned IDs with the expected ledger. This
forced schedule demonstrates a shared pagination limitation. It measures
neither natural frequency nor behavior during continued concurrent writes.
The earlier strict archive byte failure remains separate.

[First run 52535383396](https://github.com/auenkr/temporal-rs/actions/runs/52535383396)
stopped at the Go baseline before any cursor experiment. Reading the empty
input file supplied a non-nil zero-length slice. Go checks for non-nil
before parsing a token (visibility_archiver.go lines 166–170). The corrected
probe passes nil for absent input and preserves every nonempty token.
On `f8d599140` take `bfa9c89ff`, `54c81354` and this note. Skip temporary
triggers and restorations. The workflow remains manual-only.
