# Standalone dispatch pending at History replacement

`history_standalone_pending_swap` builds on the verified initial dispatch branch (`e0b23f7ee`). The original initial-dispatch runs did not replace History. GitHub Actions run `52119059598` passed at `0b5ef39b403d7b81f38f43edde40a15c13397b32`. M2 can apply that fixture-only commit after initial dispatch; it adds a separate selector, scenario and branch-specific push caller. No service change was needed.

All three Go → Go controls passed. Rust → Rust, Rust → Go and Go → Rust each passed with a stored Matching task before restart, one committed start, one completion, no second poll token and the expected result. These findings apply to the pending Matching backlog, not an unsent History transfer.

Run three Go → Go controls, then Rust → Rust, Rust → Go and Go → Rust on fresh runs and queues. The cluster helper checks the replacement executable. Require that only the History PID changes. Wait for a single Matching row in either task store before stopping History, check the scheduled run and timestamp on both owners, then poll once. Only the post-swap Describe readiness probe retries RPC reads. The raw Frontend client disables gRPC retry policies. Start and completion each have one call. Keep the existing 25-second pickup deadline and the harness's three-minute scenario limit.

In the disposable PostgreSQL database, an AFTER trigger records committed changes of `LastAttempt` data for the scenario prefix, not metadata-only updates. Decode the three expected records in sequence: scheduled with no start, started with the poll timestamp and a nonempty request ID, completed with that same request ID and timestamp. Attempt and stamp stay at one. Verify the public result separately. A second three-second poll while running must not return a task token. This measures one committed start and completion for each observed execution, not exactly-once physical enqueue, arbitrary future redelivery, or a crash before Matching accepts the transfer.

## Combined History verification

Actions `52162989457` passed at `2448582f3` on `wip/m2-pending-swap`. Artifact `17997745955` recorded three Go → Go controls, Rust → Rust, Rust → Go and Go → Rust. Each of the six runs showed one stored task, a changed History PID, scheduled state after replacement, one committed start and completion, no duplicate token in the observation window and the expected result.
