# Remaining-execution visibility check

Take `403abae06` and correction `6a6bce515` together over `2d1afc197`.
[Actions 52506357521](https://github.com/auenkr/temporal-rs/actions/runs/52506357521)
passed at `6a6bce51518f82196eeda1055a2f9b2999d6b470`.
[Artifact 18139410427](https://github.com/auenkr/temporal-rs/actions/runs/52506357521/artifacts/18139410427)
has the two byte-identical traces. The worker-batch server check and
three global isolation tests also passed.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` registers both
reclaimresources.Activities and deleteexecutions.Activities in
service/worker/deletenamespace/fx.go on temporal-sys-delete-namespace-activity-tq.
ReclaimVisibility::ensure_registry builds only the former's read-only
EnsureNoExecutionsAdvVisibilityActivity. The mutating DeleteExecutionsActivity
is absent. The registry stays outside Global::queues and server startup.
Polling that shared queue would require handling both types, worker limits,
heartbeat delivery and cancellation across retries.

The Go SDK test registry used an attempt interceptor. Rust constructed the
registry then exercised its handler directly. Each of ten cases issued a
single count on the recording provider with the all-divisions query,
namespace caller and preemptable priority.

* Zero visible and zero reported undeleted succeeded. Unavailable propagated.
* With five visible, an unchanged previous count on attempt seven emitted
  heartbeat 5 and retryable ExecutionsStillExist. On attempt eight the same
  history produced non-retryable NoProgress with no new heartbeat. A changed
  count or absent history still allowed retries.
* At or below a positive undeleted count, NotDeletedExecutionsStillExist
  carries the caller's count. [Run 52505527765](https://github.com/auenkr/temporal-rs/actions/runs/52505527765)
  exposed two initial mismatches for visibility counts 2 and 0 versus
  reported count 5. The correction uses 5 in both message and details.

Seven Rust controls rejected local context, stock namespace, incorrect
queue or type, wrong ID or name, and missing arguments before any count.
This comparison excludes malformed heartbeats, live dispatch and database
reads. The [SQL probe](worker-reclaim-sql.md) covers the separate local
count and page activities.
