# Isolated batch admission and management compatibility

**Production admission remains unsafe.** In [focused run 52926393406](https://github.com/auenkr/temporal-rs/actions/runs/52926393406) at `8264dc40f930f112d3b37866789df32a948bc276`, the real Go StartBatchOperation API admitted an isolated job. Both DescribeBatchOperation and StopBatchOperation then returned InvalidArgument with “JobId does not refer to a batch operation.” The diagnostic requires both rejections. Its green result is evidence of the blocker.

Replay via `worker-recovery.yml` with `admission_probe=true`. Only the disposable Go Frontend changes queue selection. The [eval selector](../../evals/worker/testdata/recovery_gate.go) defaults to the shared queue. It requires the fixture namespace, an explicit cancellation with a single run and no query, and an affirmative fixture file. Removing that file disables new isolated admissions. The poller implements one cancellation and a drain barrier. It does not implement production batch statistics.

| Shared Worker after takeover | Isolated run | Retry while open | Retry after drain |
|---|---|---|---|
| Rust | 01a2cb25-0b83-78fb-a323-40f48ff67f15 | Concurrent limit | Already started |
| Go | 01a2cb25-a05f-7d59-bf04-1949eabb5cdd | Concurrent limit | Already started |

The [probe](../../evals/worker/testdata/batch_version_test.go) removes the flag after the first compatible poller stops. Both retries use the original job ID after rollback. The one-open-job limit rejected the first attempt with ResourceExhausted. A compatible Go poller resumed and closed the marked workflow. RejectDuplicate rejected the next attempt with WorkflowExecutionAlreadyStarted. Public workflow descriptions verified the original run and isolated queue after both attempts. This covers an already committed start. A retry after a lost request that never committed has no persisted routing decision.

Each marked run had three isolated tasks, no legacy poller and one verified winning cancellation. After drain, a distinct explicit cancellation used the shared queue and completed via one legacy activity with one success and zero errors. Both unchanged replayers accepted legacy histories and rejected marked histories at event 7. Both version-aware replayers accepted both. The original query still reported ten successes against eleven diagnostic links in each direction. The strict gate remains unresolved.

## Required before production

Go `describeBatchJob` in `service/frontend/workflow_handler.go` and Rust `workflow_handler/batch/jobs.rs` require the shared queue. Rust was inspected in source. Only Go Frontend was exercised live. Both implementations need a trusted, durable designation of compatible jobs for management after rollback. Simply accepting arbitrary queue names would weaken job validation. Preserve type, namespace division and exact run checks. Also require supported isolated poller registration and lifecycle, completion statistics, query membership and attribution, stop handling, and consistent admission decisions across Frontends. Retain compatible pollers until all outstanding work drains. See [routing](worker-batch-isolated-routing.md) and [replay](worker-batch-version-boundary.md).
