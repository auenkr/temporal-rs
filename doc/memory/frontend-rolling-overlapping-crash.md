# Overlapping PostgreSQL and History crashes after a lost signal reply

[Focused Actions 53006145744](https://github.com/auenkr/temporal-rs/actions/runs/53006145744) passed on 933a6efba from 085e65456. [Artifacts](https://github.com/auenkr/temporal-rs/actions/runs/53006145744/artifacts/18348206424) include WAL evidence, relay events, process logs and restart.json timestamps. Select overlapping_crash alone in Frontend rolling network. The first run 53003960190 stopped because the liveness check looked up the killed History PID. The corrected check verifies the current PID and still requires that only History changed.

Each trial used fresh databases. After the replacement Frontend observed signal event 3, the relay reset the original response. The caller received Unavailable. The fixture verified the persisted request row and next event ID 4, killed the disposable PostgreSQL service, confirmed exit 137 and connection refusal, then killed and reaped the original History child with verified SIGKILL status. Both stayed offline for 17 seconds.

The same PostgreSQL container and volume restarted first. The test required a new postmaster, fresh WAL redo start and completion logs, and the unchanged SQL request row and cursor before launching replacement History. Both Frontends agreed on membership. The replacement History executable and new PID were verified before rereading event 3. The relay required exactly two sends across opposite Frontend ports with identical workflow, run and request IDs. SQL still showed one request row and next event ID 4 after retry.

All eight workflows returned the expected result with contiguous histories, one start, one signal at event 3, one timer started and fired, and one completion.

| Trial | Frontend | History | SQL recovery to reread (s) | Full interval (s) | Retry acknowledgement (ms) |
| --- | --- | --- | ---: | ---: | ---: |
| a/go | Go to Rust | Go to Go | 5.331 | 24.335 | 11.313 |
| a/rust | Go to Rust | Go to Rust | 5.326 | 23.536 | 11.111 |
| b/rust | Rust to Go | Go to Rust | 7.202 | 25.394 | 11.441 |
| b/go | Rust to Go | Go to Go | 9.057 | 27.261 | 11.648 |
| c/go | Go to Rust | Rust to Go | 5.332 | 23.524 | 11.393 |
| c/rust | Go to Rust | Rust to Rust | 5.328 | 23.554 | 11.025 |
| d/rust | Rust to Go | Rust to Rust | 9.126 | 27.331 | 11.364 |
| d/go | Rust to Go | Rust to Go | 9.259 | 27.469 | 11.490 |

Full interval starts before pre-crash SQL checks and ends at the replacement's History reread. Retry acknowledgement starts at relay arrival. Each combination ran once with one pending workflow on a single Actions runner and 5 ms delay per relay direction. Application polling started after retry. This tests overlapping outages with ordered recovery and intact storage. It does not cover disk loss, simultaneous startup, retries during downtime or sustained load.
