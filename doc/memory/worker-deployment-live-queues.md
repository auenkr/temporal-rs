# Scoped deployment missing-queue checks

[Focused Actions 52946642361](https://github.com/auenkr/temporal-rs/actions/runs/52946642361) passed at `1e08784f38e734c48b7fa585f9063d55adff8a1d` above `4891c9555`. [Artifact 18322673137](https://github.com/auenkr/temporal-rs/actions/runs/52946642361/artifacts/18322673137) retains all four outcomes. Inputs to deployment-provider.yml were public_delete=true and interrupt=false. Go was pinned to 6f1263af4e13f70502187053004d4680d582e043. A subsequent import grouping has no behavior change.

The [registration provider](../../rust/crates/temporal-worker/src/components.rs) now supplies the real Matching client to [ScopedReader](../../rust/crates/temporal-worker/src/deployment/workflow/reads.rs). This closes the activity binding left open by the [description probe](worker-deployment-scoped-description.md). Both activities share namespace-checked History discovery. IsVersionMissingTaskQueues compares queue name and type, checks the previous owner through legacy Matching DescribeTaskQueue, then requests version-specific enhanced stats for omitted queues. The existing probe implementation remains separate. No shared poller, default setting or deletion guard changed.

The [driver](../../evals/worker/testdata/deployment_provider_test.go) ran all four Go/Rust Worker and Frontend combinations with Go History and Matching. Both versions registered provider-a. The previous current provider.build also owned provider-z. Its poller stopped before a real workflow was submitted. Direct Matching reads verified ownership and traffic. All 16 system activity starts used attempt one. The normalized outcomes matched Go/Go.

| Candidate and observed traffic | Result |
|---|---|
| Unknown provider.unknown | Error containing Version provider.unknown not found in deployment |
| provider-z omitted, backlog zero and add rate zero | false |
| provider-z omitted, one pending task and positive add rate | true |
| provider-z registered by candidate, same pending task | false |

The held workflow completed on resuming the current poller. Description, dispatch, public deletion and controller restart checks also passed. The error case checks message content, not the complete failure payload. The busy sample had both signals. Separate rate-only and backlog-only cases, reassignment, mixed task types and Matching failure injection remain outside this live comparison. This tests activity dispatch directly. Promotion policy, nondefault revisions, demotion and drainage still require separate qualification before shared polling.
