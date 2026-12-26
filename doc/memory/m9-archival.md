# M9 history archival: filestore retrieval

`temporal_common::archival::read_history_page` is a blocking reader for an already
resolved directory. Go concatenates three decimal FarmHash fingerprints without
separators, then appends `_<signed close failover version>.history`. Choose the
numeric maximum only on an initial unversioned read. A continuation token wins
over a supplied version. Count events toward the page size but never split a
batch. Go reports Internal when discovery finds no version in an existing
directory, versus NotFound for a missing directory or explicit missing version.
Rust rejects out-of-range batch offsets instead of panicking on a slice.

Actions run 51901506122 passed on 3835471d with Go submodule 6f1263af.
`history-archival.yml` overlays `evals/archival/testdata/history_test.go` into
the pinned filestore package. Go encodes disposable versions 9 and 10 and reads
the first page. Rust reads both files, compares token bytes and resumes Go's
token despite a conflicting version. Go resumes Rust's token. Both formatting
checks passed. No permanent archive or external provider credentials needed.

This verifies JSONPB batch retrieval and bidirectional tokens, not a Rust archive
writer. Batches remain JSON values: no full protobuf validation or legacy enum
conversion. URI resolution, provider registration, async service integration,
cloud storage and the archive task execution path remain open.
