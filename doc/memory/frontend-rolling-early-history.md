# History startup before PostgreSQL recovery

[Focused Actions 53009715612](https://github.com/auenkr/temporal-rs/actions/runs/53009715612) passed on d87ad0951 from e30dd7b16. [Artifacts](https://github.com/auenkr/temporal-rs/actions/runs/53009715612/artifacts/18349526116) contain the first launch logs (05-history-*), supervised Go relaunch logs, test results, WAL evidence, relay events and restart.json. Select early_history alone in Frontend rolling network.

The [previous overlap test](frontend-rolling-overlapping-crash.md) started History after PostgreSQL recovered. Here the fixture launched replacement History immediately after confirming both SIGKILL exits. It held PostgreSQL offline for another 17 seconds, confirmed connection refusal before restarting it and required the same volume, WAL replay, a new postmaster and intact persisted signal state.

Each trial recorded 169 unsuccessful named History gRPC health checks during the outage. None returned SERVING or a health response. Unreachable includes RPC failures and timeouts. The fixture permits one supervised relaunch after SQL validation only when the early History child has exited with a positive code. It requires healthy services, agreement by both Frontends on membership, a verified executable and a successful History reread before retry.

- Pinned Go exited with code 1 in 27–28 ms in all four trials. All four logs show schema version lookup failed without a usable database connection. A supervised restart was required each time.
- Release Rust remained alive through the outage and became ready on the same PID in all four trials. The process can be alive while its health endpoint is unavailable. The tested outage does not establish how long startup will wait.

| Trial | History transition | Early PID to ready PID | SQL validation to ready (ms) | SQL validation to reread (ms) | Retry acknowledgement (ms) |
| --- | --- | --- | ---: | ---: | ---: |
| a/go | Go to Go | 33803 to 33979 | 5307 | 5326 | 11.187 |
| a/rust | Go to Rust | 34569 unchanged | 10086 | 10099 | 10.810 |
| b/go | Go to Go | 36131 to 36307 | 5304 | 9261 | 11.828 |
| b/rust | Go to Rust | 35339 unchanged | 10103 | 10117 | 11.485 |
| c/go | Rust to Go | 36926 to 37095 | 5309 | 5328 | 11.299 |
| c/rust | Rust to Rust | 37664 unchanged | 9836 | 9850 | 11.028 |
| d/go | Rust to Go | 39221 to 39390 | 5309 | 7267 | 11.620 |
| d/rust | Rust to Rust | 38445 unchanged | 9836 | 10707 | 11.880 |

Trials a and c moved from Go Frontend to Rust, b and d from Rust to Go. In all eight trials the replacement returned signal event 3 before retry. The relay confirmed two sends on opposite Frontend ports with identical request, workflow and run IDs. PostgreSQL retained one matching request row and next event ID 4 after retry. All workflows completed with the expected result, one signal, one timer started and fired and one completion.

For predictable startup across implementations, validate SQL availability first or supervise exits and wait for service readiness. Check the workflow read separately because it can lag membership readiness. Retry timing runs from relay arrival to SDK acknowledgement. These are individual observations on one disposable runner with preserved storage, deferred worker polling and 5 ms relay delay per direction.
