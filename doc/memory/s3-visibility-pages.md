# S3 visibility object selection and pagination

[Run 53041604176](https://github.com/auenkr/temporal-rs/actions/runs/53041604176)
passed at 1be9894f2. Both pinned Go 6f1263af4 s3store phases and Rust
mixed_s3_pages passed. No reader changes were needed.

History archival cross-read starts a temporary loopback HTTP server on the
Actions runner. It implements prefix selection, lexical order, MaxKeys,
opaque continuation tokens containing +/= and GetObject. Both SDKs read
the same four runs, each indexed under startTimeout and closeTimeout.

* Unfiltered Go returns a at 23:59:59. Rust resumes at size two for b and c
  at midnight. Go resumes for d at 00:00:01 and skips all start index
  entries through exhaustion without returning duplicates.
* A Second query at 0:00:00.999+02:00 selects the midnight wall-clock
  prefix. Both readers return b, exchange first-page cursor bytes, then
  return c with no continuation. Adjacent seconds are excluded.

The server models only the listing and download operations used here.
No live cloud, permissions, eventual consistency or failure retries were tested.
