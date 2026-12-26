# Empty visibility batch handoff

Pinned Go `processWorkflowsWithProactiveFetching` calls `recordCompletedPages` only on a task result. An empty first and final visibility page has no result, so the returned checkpoint stays at page zero. The native Rust batcher already returns its current progress here. The SDK drainage worker now also returns before incrementing the page or replacing the token. This does not change production polling or attempt to reproduce Go's wait for a heartbeat tick.

`TestDeploymentDrainage/batch-empty-handoff` uses the disposable cluster before its normal queue pollers start. Compare a pinned Go run with a Go workflow-only owner stopped after scheduling and a Rust activity and workflow finisher. Both histories go through both replayers. This is not a mid-page crash or multi-page concurrency test.

## Nonempty signal restart

Worker compatibility 51909938863, SDK job 160493399433 on 91b473cac2a1fd0e5a64f88a1f7fd915d80e6326 passed `TestDeploymentDrainage/batch-restart-{go-go,go-rust,rust-go}`. Each first owner is a subprocess. The loopback fixture supplies two visibility pages (2 + 3), forwards real signals to five disposable workflows and withholds the fourth successful response. Kill the owner only after DescribeWorkflowExecution confirms attempt one persisted token `[255, 0, 1]`, page 1, estimate 5, successes 2 and errors 0. The replacement takes the heartbeat-timeout retry, without a new count or revisiting page one.

All three cases issued seven signal RPCs in target order 0,1,2,3,2,3,4. Both repeated requests matched their originals including request IDs. Each target history contained one signal, and completion returned page 2, nil token, five successes and zero errors. Go and Rust each replayed all three 12-event histories. No new implementation discrepancy was observed. Scope: SDK drainage example, pinned Go cluster, deterministic visibility pages, concurrency one. This does not establish concurrent page ordering, real visibility pagination under mutation, or exactly-once behavior for other operations. No production polling changes.

## Concurrent signal restart

Worker compatibility 51914878519, SDK job 160510968298 on 0081ca8685781f79cfdaa2b71497093ac577820e passed all three serial controls and `TestDeploymentDrainage/batch-concurrent-{go-go,go-rust,rust-go,rust-rust}`. At concurrency two the proxy holds target 2's committed response, lets target 3 finish and holds target 4's committed response. Reaching 4 with 2 still outstanding demonstrates out-of-order completion within page two. The assertions group requests by target, not arrival order.

Each pair reached five distinct targets before the kill, but only page 1 was durable (token `[255, 0, 1]`, estimate 5, successes 2, errors 0). Each resumed from that token without recounting, repeated all three page-two requests unchanged, and left exactly one matching signal in each target history. All finished at page 2 with nil token, five successes and zero failures. Both replayers accepted all four 12-event histories. No implementation change was needed. This does not test a later page finishing before an earlier page, changing visibility results, or arbitrary concurrency.
