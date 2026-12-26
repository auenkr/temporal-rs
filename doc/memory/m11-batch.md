# Empty visibility batch handoff

Pinned Go `processWorkflowsWithProactiveFetching` calls `recordCompletedPages` only on a task result. An empty first and final visibility page has no result, so the returned checkpoint stays at page zero. The native Rust batcher already returns its current progress here. The SDK drainage worker now also returns before incrementing the page or replacing the token. This does not change production polling or attempt to reproduce Go's wait for a heartbeat tick.

`TestDeploymentDrainage/batch-empty-handoff` uses the disposable cluster before its normal queue pollers start. Compare a pinned Go run with a Go workflow-only owner stopped after scheduling and a Rust activity and workflow finisher. Both histories go through both replayers. This is not a mid-page crash or multi-page concurrency test.
