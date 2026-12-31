# Isolating the cancellation child leaves the shared parent incompatible

[Focused Actions 52932742946](https://github.com/auenkr/temporal-rs/actions/runs/52932742946) passed at `59a846e729aec8b4747041354804a2f7318b96a9` above `04a6dd4f4`. Select only `parent_replay=true` in worker-query-ledger.yml. Passing requires both negative controls to reject replay, followed by successful recovery and new admission.

The [child management probe](worker-batch-child-coordinator.md) established Describe and Stop compatibility. This follow-up used Go Frontend, History and Matching, separate namespaces, disabled SDK sticky caching and the unchanged Go system Worker or existing Rust worker-batch build. The test checked the actual replacement executable through /proc. To force the scheduling outcome deterministically, it stopped the shared coordinator after the first cancellation acknowledgment, released the isolated child, waited for completion and started the stock Worker as the only system poller. This exercises takeover without relying on which simultaneous poller wins.

Both Workers recorded WorkflowTaskFailed with NonDeterministicError and TMPRL1100. Each expected a matching ChildWorkflow command for eval-child that its activity-based implementation never produced. Identities included temporal-system@runnervmdxvd2@eval-child-go-replay and temporal-system@rust-worker-25838@eval-child-rust-replay. The parent stayed Running at 0/0 despite completed child work. A marker inside the child cannot change how an older parent replays.

## Verified recovery order

1. Keep new admission idle. Remove the incompatible poller and launch a fresh compatible coordinator on the shared queue. Both original parents completed at 2/2 with zero errors, one child each, no parent activity and one attributed cancellation per target.
2. Stop the coordinator. Restore the stock Worker and wait for open batch visibility to clear. Submit a fresh batch with two new targets. Each stock implementation scheduled one BatchActivityWithProtobuf and no child. Worker results and public Describe agreed on 2/2 with zero errors.

This sequence assumes exclusive control of the queue and no other open jobs. Visibility alone cannot fence concurrent submissions. Mixed polling and immediate rollback remain unsafe. Keep production admission unchanged until every eligible parent reader including rollback builds can replay both histories, or enforce compatible routing for the parent's entire lifetime. Moving the parent to another queue also encounters the [public management checks](worker-batch-admission-boundary.md). These explicit pairs do not resolve query undercount or establish a general rollout mechanism. No production code or strict gate changed.
