# SIGTERM while Matching serves and History starts

Starting from d22d64e1d, the [baseline](https://github.com/auenkr/temporal-rs/actions/runs/53035739342)
showed that pinned Go and Rust both kept Matching SERVING five seconds after
SIGTERM while History waited on a namespace registry scan. History did not
report SERVING. The fixture killed each pending process at that cutoff, so
the eventual exit times are unknown. The Rust prompt-exit assertion failed
as expected. Both restarts passed. See [baseline logs](https://github.com/auenkr/temporal-rs/actions/runs/53035739342/artifacts/18358329194).

TestPartialShutdown in evals/cmd/evals/partial_shutdown_test.go runs one
Matching + History process at a time in separate disposable Actions databases.
A temporary updatable view filters through a function that takes an advisory
lock on the second ordered namespace scan for temporal-system. Bootstrap
writes and point reads pass through. The test checks the blocker backend
with pg_blocking_pids and probes both named gRPC health services before
SIGTERM. If registry query shape or start order changes, revisit this gate.

Commit 24ea79940 lets SIGTERM interrupt shared startup in each iteration.
The reverse shutdown pass closes listeners and shared state for unstarted
services and drains serving services normally. Service-specific start hooks
still run under the existing deadline because they may spawn work requiring
their own cleanup. The test covers the shared registry wait only.

[Validation](https://github.com/auenkr/temporal-rs/actions/runs/53038151442)
passed including formatting. Rust exited 0 in 2,399 microseconds with the
gate held. Logs show History closed as unstarted before Matching stopped.
Go still served Matching at the five-second cutoff. After restoring the
table, both implementations rebound the same ports against their original
storage, reported SERVING for both services and exited cleanly on normal
SIGTERM. This checks restart readiness only. For durable workflow recovery
see [the namespace bootstrap fixture](history-namespace-shutdown.md).
[Validation logs](https://github.com/auenkr/temporal-rs/actions/runs/53038151442/artifacts/18360114531).
