# Live Rust and Go Frontend admission with a pinned batch parent

[Actions 52937427553](https://github.com/auenkr/temporal-rs/actions/runs/52937427553) passed on `e076f8aa3050daa1464a25b232d3930589ecbb49` above `0cae6cf46`. Select only `rust_pin=true` in worker-query-ledger.yml. This extends the [Go pin probe](worker-batch-parent-pin.md).

Both production Frontends lack a batch admission policy that sets VersioningOverride. The disposable Rust build inserts rust/evals/batch_pin.rs after batch_start in workflow_handler/batch.rs. Only eval-job gets the persistent batchprobe:v1 pin. The ordinary concurrency check and start::history_request forwarding preserve it. The Go overlay sets the same override before sending the start to History. No changes to management handlers, stock binaries, production defaults or strict counts were needed.

The two listeners shared a cluster, passed membership checks and had distinct verified executables (Go PID 27910, Rust PID 27926). Only go-control used Go for batch admission and Stop. Other arms sent batch calls directly to Rust on port 9233. The arm prefix identifies the stock Worker. Each admission persisted the exact version on temporal-sys-per-ns-tq. Both Frontends agreed on job ID, operation type, both target IDs and run IDs, state and all counts at every Describe checkpoint.

- go-control and go-pinstop each stopped with the coordinator offline after one cancellation. Parent and child terminated. Both APIs returned Failed 0/0. The first request remained recorded.
- go-pin and rust-pin each left a scheduled parent task pending for ten seconds after the child finished with only the stock system Worker available. No stock identity, failed task or timed-out task appeared in parent history. Fresh same-version coordinators drained both at 2/2 with one child and one attributed cancellation per target.
- Rust admitted fresh unpinned rollback-job after each drain. The respective stock Worker completed one legacy batch activity at 2/2 with zero errors and no child. Running Describe still reported 0/0.

Go provided History, Matching, deployment registration and SDK polling. This verifies Rust batch API forwarding with an injected pin. It leaves Rust-only registration, simultaneous admission retries, rollback during active pinned work, partial progress and query recovery open. A deployment needs consistent pin selection before first dispatch in both Frontends, registered compatible readers and retained capacity for existing pins through rollback. Never clear an existing pin to force stock takeover.
