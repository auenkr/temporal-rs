# S3 history blob handoff

At 84a657bb9 Rust had an S3 history reader but the archive writer resolved
only filestore. History now passes the namespace name into the blob header.
The configured S3 path writes numbered JSON HistoryBlob objects under
`<path>/<namespace ID>/history/<workflow ID>/<run ID>/<version>/<index>`.
Like pinned Go 6f1263af4 it accumulates whole history batches until their
estimated protobuf JSON size reaches 2 MiB. A final short blob carries
IsLast. Each part is an independent object, not an AWS multipart upload.

[History archival cross-read 53046735847](https://github.com/auenkr/temporal-rs/actions/runs/53046735847)
passed at 30a3768c6. Go uses the real history iterator with a mock persistence
reader. Rust uses in-memory SQLite with one batch per persistence page.
The loopback fixture supplies five batches grouped 2, 2, 1 and rejects the
first PUT for index 1. Go then Rust, and Rust then Go, both issued exactly
0, 1 (failed), 1, 2. The server rejects duplicate uploads of committed parts.
Go compared each complete header and body against its own iterator. Each
reader used the other's cursor after part 0 to retrieve events 3 through 5
with no remaining token. Reads supplied the close version explicitly.

## Exact JSON size boundaries and safe resume

[Run 53047743601](https://github.com/auenkr/temporal-rs/actions/runs/53047743601)
used pinned Go's NewJSONSizeEstimator to size marker batches at 2 MiB
minus one byte, exactly 2 MiB, plus one byte, and 4 MiB. The first needs
a small following batch to cross the target. The others each stand alone.
A short terminal batch gives a layout of 2, 1, 1, 1, 1. Both writer orders
attempted PUTs 0, 1, 2, 3, 4 (injected failure), 4 (retry). Go compared
all headers and bodies with its iterator and both readers checked the tail.

[Run 53048451765](https://github.com/auenkr/temporal-rs/actions/runs/53048451765)
reproduced a lost event by seeding part 0 with Go's iterator target reduced
by one byte. This deliberately models a size-estimate difference. The
ordinary pinned Go and Rust encoders agreed for the measured examples.
Previously Rust skipped the key but advanced by two batches when the
stored part contained only one.

[Run 53048908316](https://github.com/auenkr/temporal-rs/actions/runs/53048908316)
passed at e344597ba. Rust now follows each successful HEAD with GET and
checks the decoded header and body against the corresponding source
batches. A conflicting event stops the retry without another PUT. A valid
shorter part advances by its actual batch count. This adds read traffic
and requires object read access. Rust still loads source history in memory.
No checkpoint work was included. The shifted case exercises Rust resuming
Go, since pinned Go's existing-key logic remains unchanged. No live S3
bucket or concurrent mutation was tested.

## Persisted S3 iterator handoff

`HistoryProvider::archive_with_progress` accepts an optional `HistoryProgress`
scoped by the caller to a single upload, like Go's `ArchiveFeatureCatalog`.
The existing `archive` call supplies no manager. The fixture persists JSON
in temporary files between processes. Production heartbeat transport and
persistence remain the caller's responsibility. No extra S3 key is created.

`BatchIdx` is the next zero-based object index. `IteratorState` is standard
padded base64 of JSON containing `NextEventID` and `FinishedIteration`.
Go sets the terminal event cursor to zero. This differs from the reader's
pagination token. The fixture checks byte equality at interruption, then
uses the Go iterator to resume Rust and checks that Go reads no source
pages after completion.

A checkpoint has no source identity or content hash. Rust loads the full
source once per attempt and directly GETs the indicated prefix, checking
all headers and batches. It resumes HEAD checks beyond that prefix. A
missing key resets the hint and goes through normal part construction.
Malformed state falls back to ordinary discovery. A stale four-part hint
on a single short part causes GETs for 0 and 1, then reconstruction from
the actual first boundary. Changing TaskId in the first part still fails
before another PUT. This safety check is specific to the Rust writer.

| Layout | Rust source batches on retry | Rust prefix GETs | Rust remaining HEADs | Go retry MinEventID calls including EOF |
| --- | ---: | ---: | ---: | --- |
| 2,2,1 | 5 | 1 | 2 | 3,5,6 |
| 2,1,1,1,1 | 6 | 4 | 1 | 6,7 |

The Go mock returns the remaining suffix for each successful call, so it
can return the same batch more than once. Rust saves one or four HEADs
respectively and saves no source reads. A completed Rust retry checks all
three or five objects again with GET and zero HEADs. No live storage,
concurrent mutation, or real activity heartbeat service was exercised.

[Focused run 53051825457](https://github.com/auenkr/temporal-rs/actions/runs/53051825457)
passed at 771d52f42 with both handoff directions and completed retries.
