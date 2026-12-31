# Replay boundary for workflow-issued batch cancellation

**Keep the production activity path.** A version marker lets upgraded code replay an older history. It cannot make an unchanged Go or Rust Worker implement the new commands. A Rust-only switch on the shared task queue would strand marked executions on takeover or rollback.

## Experiment

The [Go probe](../../evals/worker/testdata/batch_version_test.go) reads a real completed StartBatchOperation query after each cross-language system Worker and coordinator replacement. The unmarked history contains one BatchActivityWithProtobuf schedule and two activity attempts. The separate new run reuses the protobuf workflow name on an isolated eval queue. Its input is a copy with a new job ID, an empty query and one explicit already-closed member. This isolates the command transition without requesting a new side effect. It does not implement query freezing or production counts.

The isolated Go workflow calls GetVersion with change ID `eval-source`, default -1 and maximum 1 before any command. Missing markers on replay use the existing BatchWorkflowProtobuf. A new run records version 1 and requests one external cancellation. The [Rust test](../../rust/evals/batch_version.rs) uses the corresponding get_version call and delegates -1 to the existing batcher::run. Actions compiles this module only in its temporary checkout. Both replayers consume the same captured histories. The version-aware paths test command compatibility, not byte equality of output payloads or public memo semantics.

[Initial run 52917863389](https://github.com/auenkr/temporal-rs/actions/runs/52917863389) found the expected rejection but the Rust assertion required the wrong error variant. The command state machine returned IllegalState. The corrected negative controls require the exact TMPRL1100 cancellation diagnostic at event 7 in both languages.

## Deployment requirements

Go Frontend currently starts the protobuf workflow on the shared per-namespace Worker queue. Both Go registrations in `go/service/worker/batcher/fx.go` and the native Rust registrations in `rust/crates/temporal-worker/src/batcher.rs` use the activity contract. The separate SDK Core reservation adapter also schedules an activity. A host-local flag cannot enforce which binary handles the first or subsequent workflow tasks.

Before enabling new runs, deploy compatible readers everywhere including rollback candidates or route a distinct workflow type to an isolated compatible queue for its entire lifetime. Pin selection durably before the first divergent command. A version-aware first task can select version 1 for an unstarted execution even if it was submitted before rollout. A strict submission cutoff therefore needs an explicit start-time decision. Retain the old branch for every unmarked history and test takeover and rollback before routing traffic.

The [eleven-member prototype](worker-query-source-rust.md) counts winners from target histories outside the workflow. Production also needs bounded durable query membership, deterministic verification of winning events, compatible progress and batch_operation_stats memo publication, cancellation handling, rate limits and retries. An external acknowledgment can be a no-op. Leave the [strict gate](worker-batch-count-parity.md) in place.

## Verified replay matrix

[Focused Actions 52920286181](https://github.com/auenkr/temporal-rs/actions/runs/52920286181) passed at `eb46732fbd1d06a9b73c6ae92399d7d86cde4072` above `98e57e7a49`. Dispatch `worker-recovery.yml` with `version_probe=true`. Results were identical for histories captured during Go-to-Rust and Rust-to-Go takeover.

| History | Go unchanged | Rust unchanged | Go version-aware | Rust version-aware |
|---|---|---|---|---|
| Unmarked activity | Pass | Pass | Pass | Pass |
| Version 1 external cancellation | TMPRL1100 event 7 | TMPRL1100 event 7 | Pass | Pass |

Both real query jobs still reported ten successes against eleven diagnostic links. The separate marked workflow was started by the Go eval implementation on the isolated queue. This did not verify a production route for new runs, Rust marker creation, or safe rollback on the shared queue.
