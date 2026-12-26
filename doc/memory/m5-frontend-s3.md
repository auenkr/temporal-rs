# S3-compatible Frontend archive reads

Branch `t3/m5-s3-archive` extends the unmodified filestore tip `8396130c8`.
Review the delta from that commit. The Go pin is `6f1263af4e13f70502187053004d4680d582e043`.
Only Frontend changes implementation. Go History publishes to S3 and removes
the live execution; Worker and Matching remain Go. No Rust archival writer.

Actions `51998698833` passed at `3525ec9721d8817fed024c2cf187f5e776a63ff5`.
Dispatch `frontend-s3.yml` on this branch for `EVALS_SCENARIO=frontend_s3`.
The job runs Moto 5.1.11 on 127.0.0.1:9000 with disposable credentials,
no external account, separate PostgreSQL databases and fresh namespaces.
It adds path-style s3store settings to a copy of the embedded template and
checks four distinct PIDs and executable paths for each `evals run`. The
ordinary `frontend_archive` filestore comparison passed at the same commit
in `51998723892`. CI `51998064817` check passed on the same Rust sources;
its subsequent automatic broad matrix was cancelled. No broad matrix claim.

- Go and Rust reject an absent host and a nonexistent bucket for each archive
  target with masked Unknown hashes `78caa285` and `4db73244`. Async validation
  performs HeadBucket before persisting a nonempty S3 URI. Filestore remains
  separate. No external endpoints are needed in the comparison.
- Two executions per side have spaces, slash and plus in their IDs. Three
  800000-byte signals per run force Go to publish multiple history blobs.
  Once live Describe returns NotFound and visibility count reaches zero, every
  event matches the live history. The first archive cursor is exactly
  `{"CloseFailoverVersion":0,"BatchIdx":1}`. Absent version prefixes and
  missing blob 99 return NotFound; malformed JSON returns InvalidArgument.
- S3 is not the filestore query dialect. Use workflowID or workflowTypeName
  indexes, with startTimeout or closeTimeout and optional time precision.
  Empty queries scan only type keys and skip start rows, continuing through
  filtered S3 pages. Pass the opaque ListObjectsV2 continuation through, not a
  filestore timestamp cursor. Page size one returns both executions exactly
  once. Tests also cover ID lookup, second-precision start and close indexes,
  absent IDs and invalid status filters. Go hit its default namespace visibility
  quota in `51998208000`; this fixture alone sets it to 100 for both sides.

Integration: preserve async `ArchivalUris` implementations and the cloned
providers in Frontend production setup. The locked AWS SDK adds build cost to
temporal-persistence. Only configured S3 clients require region and static
environment credentials (optional session token); no automatic refresh or
instance metadata. HTTP endpoints are restricted to loopback. Moto does not
prove AWS IAM, signature enforcement, TLS, virtual-host addressing, throttling,
provider-specific errors or credential rotation. History reads collect a full
blob and select the highest numeric version from the first delimiter listing,
as in the pinned Go reader. Visibility tokens are tested within each run, not
by exchanging them across different namespaces or storage implementations.
