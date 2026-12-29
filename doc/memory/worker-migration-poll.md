# Catchup through the isolated Worker service

Base `445af6982`. The registry probe covered SDK callbacks without
network polling. This test starts the Rust Worker service against pinned
Go Frontend, Matching and History on disposable Actions PostgreSQL. The
Go control uses the pinned server's exported `migration.CatchupWorkflow`
inside a Go SDK worker with mock callbacks in a separate namespace.

The Rust server needs feature `eval-migration-catchup`, the existing
`TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE=evals-migration-<suffix>` guard
and `TEMPORAL_WORKER_MIGRATION_MOCK=1`. Neither ordinary worker builds
nor setting the namespace alone binds the mock. It rejects local calls,
unexpected workflow or activity types, queues and tenant values. No
remote cluster client is provided. Keep the mock out of production.

## Queue semantics

Pinned Go `service/worker/migration/catchup_workflow.go` sets no activity
queue override. A catchup started on `default-worker-tq` sends the
start event, WaitCatchup and the finish event to that same queue.
The fixture disables eager activity execution in Go History. Matching's
DescribeTaskQueue checks activity poller identity. The two dedicated
migration queues are checked for Rust pollers only. Catchup does not
exercise dispatch on those queues.

Both owners run success and retry cases. The retry mock returns a
retryable RetryOnce error on the first wait. Temporal records the final
activity start at attempt two with the previous failure. The history
check links each schedule to its start and completion, checks the
worker identity, lifecycle payloads, wait options and four completed
workflow tasks, and rejects failed or timed-out workflow tasks. The
artifact retains raw protobuf histories and service logs.

## Results

[Actions 52269697790](https://github.com/auenkr/temporal-rs/actions/runs/52269697790)
passed at `d2abf8d92f47b12eb7bc7574c744de7ac97c889d` with Go
`6f1263af4e13f70502187053004d4680d582e043`. Artifact `18038273980`
contains go-success.pb, go-retry.pb, rust-success.pb and rust-retry.pb.
The test verified all four histories and observed the Rust service
identity on all three activity queues. Both formatting patches were empty.
This covers catchup only, with no ownership swap or real migration work.

The first run (52268374262) stopped at the Go control because History
capped WaitCatchup's start-to-close timeout at the 90-second workflow
execution timeout. Use a two-hour workflow timeout and a 90-second
client wait to preserve the one-hour history assertion.
