# Natural drainage and eviction after Worker takeover

[Focused Actions 52959774688](https://github.com/auenkr/temporal-rs/actions/runs/52959774688) passed at `e6e8f4c118cc781c292ae37f6079d3a3633dcb71` above `3c171f2b2`. [Artifact 18327558941](https://github.com/auenkr/temporal-rs/actions/runs/52959774688/artifacts/18327558941) includes the provider logs, eight parent histories, Rust replay log and empty runner formatting patch. Dispatch deployment-provider.yml with eviction=true, interrupt=true and public_delete=true. Go Frontend, Matching and History used pin 6f1263af4e13f70502187053004d4680d582e043.

The SDK adapter already handled GetVersionDrainageStatus. The scoped registration and deletion provider scheduled it without a handler. The new binding uses its own namespace and the real Frontend CountWorkflowExecutions API with the same version, Pinned behavior and Running status filters as Go. Count errors remain retryable. Only zero reports drained. The scoped refresh interval follows Go's three-minute namespace default. The default capacity remains 100 and shared deployment polling stays disabled.

The [eviction eval](../../evals/worker/testdata/deployment_eviction_test.go) extends the [controller crash case](worker-deployment-eviction-crash.md). At namespace capacity three, reactivation started drainage of provider.last. A registration failed while it was draining and still present in Matching. The fixture replaced the Worker after observing the pending grace timer in the version history. It followed that exact run through timer firing and checked the activity input, first attempt and drained result. No clock override or forced drained state was used.

- Go → Rust had timer event 9 in b88c547b-3eb1-4582-bd5d-15b5326a5305. Rust PID 25136 completed the activity. The whole case took 255.26 seconds.
- Rust → Go had timer event 9 in 60a42a56-c65b-4a02-9e18-fab4306aa4d6. Go PID 28031 took over and the Go system Worker completed the activity. The whole case took 254.23 seconds.

Both parent and Matching reported drained before the next registration. Automatic eviction then closed last and removed it from both stores. Current routing and the actively polled busy version survived. The earlier ramping protection and crash checks passed. Go and Rust replayed four eviction histories per direction with the default capacity getter.

This covers the first visibility check with zero pinned executions. A positive count followed by a later refresh, configurable intervals and shared queue readiness remain unverified.
