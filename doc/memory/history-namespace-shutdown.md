# History shutdown during system namespace initialization

After service construction, Rust bound listeners before initializing system
namespaces. It did not poll the stop future again until services had started.
The [baseline](https://github.com/auenkr/temporal-rs/actions/runs/53032435824)
used the pre-fix release from run 53028523855. Both pinned Go and Rust were
still waiting for the namespace insert five seconds after SIGTERM. Rust
failed the two-second exit requirement. See the [baseline logs](https://github.com/auenkr/temporal-rs/actions/runs/53032435824/artifacts/18357926418).

Commit 6386cf19d selects between shutdown and namespace initialization in
shared startup. On shutdown it releases bound listeners and shared resources
in reverse construction order, skipping drain hooks for unstarted services.
The namespace budget remains 30 seconds. Service start and running-service
shutdown are unchanged.

The [focused validation](https://github.com/auenkr/temporal-rs/actions/runs/53033197239)
passed, including formatting. Rust logged the namespace shutdown marker and
exited with status 0 in 4,231 microseconds after SIGTERM. Go was still blocked
at five seconds and required fixture cleanup. The cutoff leaves Go's eventual
exit time unknown. Sampled History gRPC health checks timed out on both arms
while blocked. A bound socket alone cannot establish readiness.

TestHistoryNamespaceShutdown in evals/cmd/evals/namespace_shutdown_test.go
uses separate disposable PostgreSQL databases with Go peers. It records a
signal before starting a worker, stops History normally, holds a SHARE lock
on namespaces and checks pg_blocking_pids for the replacement's pending
RowExclusiveLock before sending SIGTERM. After releasing the lock, both
implementations restarted normally and recovered the same signal at event 3.
The worker completed with the expected result and contiguous history with
one start, one signal, one timer start and fire, and one completion.
See the [validation logs](https://github.com/auenkr/temporal-rs/actions/runs/53033197239/artifacts/18357998430).
This measures one History process per arm and does not cover interruption
during the later service start loop.
