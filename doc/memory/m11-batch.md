# Empty visibility batch handoff

## Native component and SQL cursor handoff (paused)

83b721cf2e415ffe561afe6158de4be55b836eb9 packages the existing native batch clients in `batcher::Component`, preserving the opt-in namespace selector. `TestWorkerCLI/visibility-{go-to-rust,rust-to-go}` uses Go Frontend's `frontend.visibilityMaxPageSize=2`, not a Worker override, checks an actual persisted cursor against SQL, crashes the owner and replaces only that service. Check Worker compatibility 51930334955 and CI 51930348227 before integration; validation was pending when priority changed to Matching. Coordinate with M3's separate restore registration.

Pinned Go `processWorkflowsWithProactiveFetching` calls `recordCompletedPages` only on a task result. An empty first and final visibility page has no result, so the returned checkpoint stays at page zero. The native Rust batcher already returns its current progress here. The SDK drainage worker now also returns before incrementing the page or replacing the token. This does not change production polling or attempt to reproduce Go's wait for a heartbeat tick.

`TestDeploymentDrainage/batch-empty-handoff` uses the disposable cluster before its normal queue pollers start. Compare a pinned Go run with a Go workflow-only owner stopped after scheduling and a Rust activity and workflow finisher. Both histories go through both replayers. This is not a mid-page crash or multi-page concurrency test.

## Nonempty signal restart

Worker compatibility 51909938863, SDK job 160493399433 on 91b473cac2a1fd0e5a64f88a1f7fd915d80e6326 passed `TestDeploymentDrainage/batch-restart-{go-go,go-rust,rust-go}`. Each first owner is a subprocess. The loopback fixture supplies two visibility pages (2 + 3), forwards real signals to five disposable workflows and withholds the fourth successful response. Kill the owner only after DescribeWorkflowExecution confirms attempt one persisted token `[255, 0, 1]`, page 1, estimate 5, successes 2 and errors 0. The replacement takes the heartbeat-timeout retry, without a new count or revisiting page one.

All three cases issued seven signal RPCs in target order 0,1,2,3,2,3,4. Both repeated requests matched their originals including request IDs. Each target history contained one signal, and completion returned page 2, nil token, five successes and zero errors. Go and Rust each replayed all three 12-event histories. No new implementation discrepancy was observed. Scope: SDK drainage example, pinned Go cluster, deterministic visibility pages, concurrency one. This does not establish concurrent page ordering, real visibility pagination under mutation, or exactly-once behavior for other operations. No production polling changes.

## Concurrent signal restart

Worker compatibility 51914878519, SDK job 160510968298 on 0081ca8685781f79cfdaa2b71497093ac577820e passed all three serial controls and `TestDeploymentDrainage/batch-concurrent-{go-go,go-rust,rust-go,rust-rust}`. At concurrency two the proxy holds target 2's committed response, lets target 3 finish and holds target 4's committed response. Reaching 4 with 2 still outstanding demonstrates out-of-order completion within page two. The assertions group requests by target, not arrival order.

Each pair reached five distinct targets before the kill, but only page 1 was durable (token `[255, 0, 1]`, estimate 5, successes 2, errors 0). Each resumed from that token without recounting, repeated all three page-two requests unchanged, and left exactly one matching signal in each target history. All finished at page 2 with nil token, five successes and zero failures. Both replayers accepted all four 12-event histories. No implementation change was needed. This does not test a later page finishing before an earlier page, changing visibility results, or arbitrary concurrency.

## Cross-page completion and mixed outcomes

CI 51921674289 on formatting-only c2f7930387d9fd3a1958d0a02358c69d3d6e41a8 passed checks, service swaps and all eight Worker controls after the initial rustfmt diff in 51920436093.

Pinned Go `processWorkflowsWithProactiveFetching` fetches the next page after submission, not completion. `recordCompletedPages` only publishes a contiguous completed prefix. The native Rust batcher already separates submission from completion. The SDK worker instead drained each page before starting another. It now shares the native `Pages` tracker and heartbeat representation, polling list RPCs alongside a single bounded set of target futures. No additional processor or polling capability is enabled.

Worker compatibility 51920395694 on 7de0a16b371d696335944ea928eb00073a529919 passed `TestDeploymentDrainage/batch-cross-page-{go-go,go-rust,rust-go,rust-rust}` and the earlier controls. Four visibility pages contain targets `[0,1]`, `[2]`, `[3]`, `[4]`. With two configured processors, target 0 gets one retryable FailedPrecondition then succeeds, 1 and 3 always return InvalidArgument. Hold the successful response for 2, let 3 fail, and wait for 4's committed signal. Reaching 4 proves the workers used the free processor for later pages while 2 remained unresolved. The proxy never submits tasks itself.

All pairs persisted page 1, token `[255,0,1]`, estimate 5, one success and one failure. After the hard kill only pages 2–4 were listed again. Target 1 was attempted once, 3 once per activity attempt, and all repeated requests were identical. Only 0, 2 and 4 had effects, exactly once each. Final page 4 had three successes, two failures and nil token. Both engines replayed all four 12-event histories. Results cover controlled visibility and signal processing, not mutations in the visibility store or every operation type.
