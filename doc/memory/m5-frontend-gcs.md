# Frontend GCS archive reads

Branch `t3/m5-gcs-archive` extends `t3/m5-s3-archive` at `1c9a87405` without
moving the S3 or filestore branch. Go is pinned to
`6f1263af4e13f70502187053004d4680d582e043`. Run `frontend-gcs.yml` on Actions:
`EVALS_SCENARIO=frontend_gcs`, direct gRPC on `127.0.0.1:7233`, separate
PostgreSQL databases for all-Go and `FRONTEND_IMPL=rust`. Both sides check
four distinct PIDs and executable paths. History, Matching and Worker stay Go.

- Paired run `52001067462` passed. `52002061328` passed with stricter controls
  on `e3d28097ee708f15ead04cab8c67711be5aa2f0a`. The latter also asserts a
  successful synthetic token exchange and four history plus eight visibility
  objects across the two clusters. Each cluster starts two executions, sends
  three signals per execution, terminates and waits for live deletion.
- On the identical formatted Rust tree `7c638056b134a82f8f7dbb2a1642f064d522a846`,
  paired S3 `52001486934`, filestore `frontend_archive` `52001483210` and
  the check job of `52001158652` passed.
- `52000701666` showed that an absent bucket at registration returns NotFound
  with the storage client's 404 detail, not Unknown. Missing path or host
  returns Unknown with hash `57a76856` for either target. Absent history is
  NotFound, missing explicit part is Unavailable, bad tokens InvalidArgument.
- History keys concatenate three decimal Farm fingerprints, then version and
  part. The JSON array holds whole batches. Page size one advances
  `BatchIdxOffset` from 1 through 4, then exhausts the token; the joined events
  equal the live protobuf. This tests five batches in one part, not a transition
  between objects or competing close versions.
- Empty visibility scans use only `closeTimeout` with `{"Offset":1}` then no
  token. Nonempty filters require start or close time and precision. Match
  workflow type, workflow ID and run ID hashes on the basename only: the sink
  contains underscores. The offset counts matches, not scanned objects or GCS
  service pages. The eval covers both second indexes and a missing day match.

The runner uses fake-gcs-server v1.52.3 in memory on loopback port 4443 and a
throwaway service account with a local token responder on 4444. The responder
requires an assertion but does not verify signatures. Only the synthetic
identity and endpoint pair can use HTTP. Normal configured GCS clients require
a service account JSON file and the Google HTTPS token endpoint; no ambient
metadata fallback. No cloud account, IAM, TLS, rotation, large service listings,
Rust publication or cross-cluster cursor exchange was tested. Credentials and
keys stay on the disposable runner, outside uploaded JSON reports.

## Multipart follow-up

`t3/m5-gcs-multipart` at `9345741328f17a1aef41adb5c1e6186093b213f2`
passed both jobs of Actions `52004197354`. Each runs `frontend_gcs` all-Go
then Rust-only Frontend with synthetic credentials and a fresh loopback
emulator per job. The stock job retains the single-part control above.

Pinned Go's `service/history/archival/archiver.go` supplies no progress
manager. `common/archiver/gcloud/history_archiver.go` advances the part number
only when one is present. For multipart publication only, the Go build overlay
in `evals/scripts/gcs-progress.py` supplies a nonpersistent progress manager
at that History call site. Neither reader, the Go iterator, the 2 MiB target,
the encoder nor the object writes are patched. This proves reader behavior,
not stock multipart publication or durable restart from saved progress.

Five 800,000-byte signals yield eight events in seven batches across parts
0/1/2 (3/2/2 batches). Page size one verifies six exact Go JSON cursors,
including both offset resets, and joins to the live protobuf. Size two checks
both crossings, an exact boundary and exhaustion. Deleting part 1 leaves 0
and 2: starting on 1 or crossing from 0 returns Unavailable, `storage: object
doesn't exist`, without a partial page. Direct resume on 2 still succeeds.
All four executions agreed, so no Rust change was needed. `52003783942`
exposed a fixture assumption: fake-gcs-server returns 200 rather than 204
on DELETE. The subsequent read failures and remaining object counts verify
the deletion independently.
