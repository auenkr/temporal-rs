# S3 visibility time prefixes

History archival cross-read overlays a test into pinned Go 6f1263af4's
s3store package. It calls NewQueryParser and constructTimeBasedSearchKey
directly, with no AWS client or bucket. The temporary JSON file holds
prefixes relative to ns/visibility/ or exact parser errors.

[Baseline 53040185891](https://github.com/auenkr/temporal-rs/actions/runs/53040185891)
at 8318a2f48 showed five differences in twelve cases. Go formats the
input's local wall time for S3. Converting to UTC first selected the
wrong day for +02:00 and the wrong hour for -03:30. Go also accepted
single-digit hours at minute and second precision and reported an
out-of-range hour explicitly. Numeric nanoseconds and precision errors
already matched. Filestore comparisons and GCS prefix formatting retain
UTC semantics. The fixture does not exercise object storage or establish
parity for every malformed timestamp.

[Run 53040552461](https://github.com/auenkr/temporal-rs/actions/runs/53040552461)
passed at 4f9049df6. The Go s3store overlay and Rust s3_time_prefixes
matched all twelve outcomes, and the GCS UTC regression check passed.
