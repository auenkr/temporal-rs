# Standalone History PollActivityExecution

From be268a7e4 pick c46d1822e (History) and 58f5f7d13 (eval selector and scenario). Skip branch-only workflow ccf673387. In handler/standalone.rs keep the explicit Poll method above Start, remove only the Poll stub, and preserve adjacent operator routes. The macro allows zero stubs. No shared startup or frozen branch edits.

The prior Describe long-poll branch de452fa1a still stubbed Poll. This route reuses its deadline and lease-safe notification pattern, not its Describe token semantics. It resolves the run, watches under the lease, releases before sleeping, and rechecks on notification under one namespace-configured timeout with caller buffer. Terminal reads return the actual run, stored outcome and RequestData Nexus context. Expiry returns a present empty frontend response.

Actions 52226243170 job 161503421073 at ccf673387 passed history_activity_poll against pinned Go 6f1263af4e13f70502187053004d4680d582e043 then Rust History, each with distinct Go Frontend, Matching and Worker processes and disposable PostgreSQL. Direct ActivityService calls on port 7234 disabled gRPC retries. Both returned NotFound for missing activity and wrong run. A 4s caller deadline produced empty success in 3.001444141s Go and 3.002171393s Rust. An explicit running poll stayed pending for 1s, woke on completion, and returned the payload and Nexus context. Latest lookup agreed. After ID reuse the original explicit run retained its result while the latest run returned the exact application failure, nonretryable retry state and Nexus context.

One iteration per owner, not a latency benchmark. No custom cap, crash during polling, cancellation outcome, or concurrent reuse during an outstanding poll was tested.
