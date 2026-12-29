# SDK child cancellation propagation

The audit at `d0a8becae` covered cancellation of independent batch targets. The separate parent-close policy fixture ends the parent before observing the child. The [new public SDK canary](../../evals/cmd/sdk-canary/child_cancel.go) keeps the parent alive to observe typed errors and exercise an unaffected sibling.

[Run 52523200036, job 162497581465](https://github.com/auenkr/temporal-rs/actions/runs/52523200036/job/162497581465) passed on `3a345359afe2ab30df8d7ba37800c3b59105b8e3`. Each homogeneous stack used the official Go SDK v1.51.0 and fresh disposable PostgreSQL 17.5 databases. Go was pinned at `6f1263af4e13f70502187053004d4680d582e043`. The [workflow](../../.github/workflows/temporal-sdk-child-cancel.yml) is manual-only.

| Run | Go | Rust | Events per arm |
| --- | --- | --- | --- |
| Parent | 01a2c1d9-344f-7cd8-ae55-83f4dfdc2b9a | 575b2ccf-8095-4ad4-8814-2bd626268d17 | 78 |
| Context | 01a2c1d9-349e-7547-9645-e02636515b5f | 935bf833-fc10-4dab-bd50-93e21ae916bf | 14 |
| External | 01a2c1d9-34d3-735d-97e6-d334ed38652c | c7c21d91-d7cc-4627-83e0-222be84f1664 | 14 |
| Activity | 01a2c1d9-3502-7951-8e5c-f6d3732b79a2 | 819b8789-da3d-432d-b255-a10196c88624 | 14 |
| Control | 01a2c1d9-347d-7b19-8201-19eca8613645 | b0fd3411-0e2a-40aa-be1e-64f215596cbb | 14 |

Each child signaled its run ID before the parent acted. With WaitForCancellation enabled, the parent canceled the first target's child context, requested external cancellation of the second by ID and run, then invoked a remote activity to cancel the third via the SDK client. The parent received a ChildWorkflowExecutionError wrapping cancellation on each future. The client independently observed cancellation. Each target recorded one request and one canceled close. The control remained pending until explicitly released and returned control-survived. Parent and control completed without cancellation.

Both arms passed child start and close linkage, request acknowledgments, result comparison, closed visibility and SDK replay of all five histories. The [SQL checker](../../evals/cmd/check-canary-sql/child_cancel.go) matched every public event, execution, current pointer and visibility row. It rejected five mutated running pointers per arm. The sample event counts are observations. Timing can affect workflow task grouping.

[Artifact 18146061501](https://github.com/auenkr/temporal-rs/actions/runs/52523200036/artifacts/18146061501) has seven-day retention and SHA-256 `37ce471979d88417fc453e2e654aa530796bdea8ab613a30abf8c96e0d02b527`. No runtime edits were required. This covers sequential cancellations after readiness, without parent termination, mixed services, takeover, racing child completion or lost replies.
