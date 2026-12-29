# Execution scanner startup in isolated Workers

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 checks the execution
scanner flag and excludes SQL before adding its queue and cron in
`service/worker/scanner/scanner.go`. The task queue scanner has the opposite
store condition. Sharing its five-day run timeout would change execution scans.

On base 9a4bea384, `Global::bind_scheduled_executions` requires a dedicated
`evals-` namespace, an injected activity and Frontend, and the enabled setting.
Disabled or SQL returns false. Rust's default_store_type also reports nosql
for an absent store, so require an explicit Cassandra or custom store and
reject ambiguous configurations. Queue binding must succeed before installing
the starter. Duplicate registration cannot upgrade a manual inventory binding
to scheduled work. The existing SQL dry-run path still uses bind_scanner.
The global loop cancels and joins all startup retries before draining workers.

## Evidence

* [52569909759](https://github.com/auenkr/temporal-rs/actions/runs/52569909759)
  at 8771c7442 failed at rustfmt after all 12 pinned Go eligibility cases,
  shutdown, and the option export passed. Rust passed 34 tests with three
  unrelated live migration tests ignored and 68 filtered. The Go overlay
  in `evals/worker/testdata/execution_start_test.go` supplied the ID, type,
  queue, twelve-hour cron, AllowDuplicate and zero run timeout. Rust compared
  both attempts across Unavailable then typed AlreadyStarted, checked new
  request IDs and verified pre-cancellation issued no additional call.
* [52571100284](https://github.com/auenkr/temporal-rs/actions/runs/52571100284)
  at c3f435f66 passed the formatting-only recheck after two line wraps.
  The retained manual workflow runs both checks. No combined green run is claimed.

These are mocked registration and request tests. No stock activation, live
NoSQL scan, repair, or end-to-end cron firing was exercised. A real concrete
execution enumerator and supported storage adapter remain prerequisites for
normal startup. Keep the SQL inventory manual and bounded.
