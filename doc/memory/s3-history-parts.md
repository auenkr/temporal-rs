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

Rust re-reads and validates the source history in memory on retry and skips
existing keys by HEAD. There is no persisted iterator checkpoint or integrity
check on pre-existing objects. This assumes immutable source history and
matching chunk boundaries. The fixture stays away from exact byte thresholds
where different JSON encoders may estimate different sizes. No live bucket,
credential handling, or process crash was exercised.
