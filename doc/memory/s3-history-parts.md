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
