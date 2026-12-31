# Deployment queue traffic and ownership

[Focused Actions 52948620748](https://github.com/auenkr/temporal-rs/actions/runs/52948620748) passed on `4aae6116f030470412dad631007ec026229084f7` above `d1c2e8165`. [Artifact 18323229012](https://github.com/auenkr/temporal-rs/actions/runs/52948620748/artifacts/18323229012) retains the four provider outcomes. Run deployment-provider.yml with public_delete=true and interrupt=false. Go pin was 6f1263af4e13f70502187053004d4680d582e043.

All four Go/Rust Worker and Frontend pairings matched Go/Go across eight IsVersionMissingTaskQueues cases each. All 32 activity starts were first attempts. The [fixture](../../evals/worker/testdata/deployment_provider_test.go) reads the current owner and provider:build stats from live Go Matching before and after each traffic decision. A pinned query with no answering poller produced add rate without durable backlog. A real workflow then waited on provider-z until the measured rate expired.

| Candidate omits provider-z | Backlog | Add rate | Missing |
|---|---:|---|---|
| Original owner provider.build | 0 | Zero | No |
| Original owner | 0 | Positive | Yes |
| Original owner | 1 | Positive | Yes |
| Original owner | 1 | Zero | Yes |
| Reassigned to other.new | 1 | Zero | No |
| Original owner restored | 1 | Zero | Yes |

With the same task pending, adding provider-z to the candidate changed the result to false. The original poller resumed and completed the workflow. The unknown version control returned the expected error. No scoped implementation gap was observed. Shared polling remains disabled and defaults are unchanged.

Reassignment used SyncDeploymentUserData on disposable Matching to set a second deployment's routing record at revision 2 and clear it at revision 3. This tests the live activity's decision, not the public promotion lifecycle. Go supplied History and Matching. Mixed queue types, Matching failures and Rust peer services remain outside this comparison. See [initial provider evidence](worker-deployment-live-queues.md).
