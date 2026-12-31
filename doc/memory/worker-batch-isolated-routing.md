# Isolating versioned cancellation during rollback

[Focused Actions 52923207610](https://github.com/auenkr/temporal-rs/actions/runs/52923207610) passed at `06a89c2268a1e1c7dd6a1d773042b845b3090add` above `208e3079e`. Dispatch `worker-recovery.yml` with `routing_probe=true`. Both cases used the [same protobuf workflow type](worker-batch-version-boundary.md) on distinct queues.

| Prior system Worker swap | Shared Worker during drain | Marked tasks | Legacy starts on isolated queue | New shared job |
|---|---|---:|---:|---|
| Go to Rust | Rust | 3 | 0 | 1 success, 0 errors |
| Rust to Go | Go | 3 | 0 | 1 success, 0 errors |

The [Go eval](../../evals/worker/testdata/batch_version_test.go) submitted a single live target through ExecuteWorkflow on `eval-version`. Before a compatible poller started, the history contained only the start and isolated task schedule. The initial compatible Go poller selected version 1, canceled the target and waited for a drain signal. The target recorded exactly one request from this source run and initiation event 7.

After stopping the initial poller, the fixture signaled the open execution and returned admission to StartBatchOperation. The stock replacement system Worker completed a separate job through one BatchActivityWithProtobuf on `temporal-sys-per-ns-tq` while the marked task stayed pending on `eval-version`. A second compatible Go poller replayed and closed the original run. Every marked task schedule named the isolated queue and every start and completion identified a compatible poller. Sticky execution was disabled for the eval SDK processes.

Both unchanged replayers accepted both legacy histories. Both rejected the marked histories at cancellation event 7 with TMPRL1100. Both version-aware replayers accepted all histories, including [Rust replay of the drain signal](../../rust/evals/batch_version.rs). The original query still reported 10 successes against 11 diagnostic links in each direction. The strict gate remains unresolved.

## Rollback limit

Stop new versioned admissions first. Retain compatible pollers for every open or retryable marked run until they drain. Removing them left work pending in this experiment. Never redirect those runs to legacy pollers. The real batch API still selects the shared queue. Production needs explicit admission routing, isolation of compatible pollers, tracking of outstanding executions and protection against new starts during drain. This experiment switched submission APIs manually, used one marked run per direction and did not test automatic rollback, sticky routing, resets or concurrent mixed-version polling. No production route or default changed.
