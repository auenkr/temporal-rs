# Task queue cleanup while ownership changes

[Actions 52554825389](https://github.com/auenkr/temporal-rs/actions/runs/52554825389/job/162606369706)
passed at `bf1eada03` based on `4c4ff3482`. The [manual workflow](../../.github/workflows/scanner-range-takeover.yml)
builds the scanner example, pinned Go server and overlay fixture once.
It runs Go and Rust scanner workers against disposable PostgreSQL 17.5
and MySQL 8.4 stores. All four histories reached activity attempt one,
matched within each store after normalization and replayed in both engines.

## Cleanup and repair dependencies

Pinned Go `6f1263af4` starts the task queue workflow for an enabled SQL
default store in `service/worker/scanner/scanner.go`. The activity uses
the classic task manager across namespaces. The scanner's queue name
does not isolate deletion. Keep the server's opt-in, loopback SQL and
database restrictions. The fixture uses `temporal_scanner_eval` only.

Go's `taskqueue/handler.go` and Rust's `scanner/taskqueue.rs` both read
the main subqueue in batches of 16 and retain a mixed batch. They
complete fully expired batches through the last expired ID, then attempt
metadata deletion on a short batch without another read. The 48-hour
idle check, exclusive assignment and scanner prefix use the listing.
Only the conditional delete with that listed range protects a newly
acquired queue. A failed range comparison must leave the replacement
intact. Resource exhaustion is retryable for metadata deletion.

The pinned task queue workflow has no separate repair activity. It
does not reconstruct missing metadata, reconcile orphaned subqueues or
scan fair tables. Execution validation, namespace retention and history
branch cleanup are separate paths. Extending deletion to those records
would require separate ownership and liveness evidence. Production
registration and target guards were unchanged.

## SQL regression

The [fixture](../../evals/worker/testdata/scanner_test.go) holds expired
IDs 900000 through 900002 on a 49-hour idle queue. After observing the
scanner's blocked task delete it uses the Go task manager to advance
range 7 to 8 and commit live task 900100. It confirms the wait again
before releasing the lock. A second idle queue stays at range 7.

All four cases deleted exactly three tasks and one queue. The unchanged
control disappeared. The replacement retained range 8, the full metadata
protobuf and exactly one matching live task including its new run ID.
The test models takeover through persistence. It does not run a new
Matching owner on the seeded queue or test a database crash.
