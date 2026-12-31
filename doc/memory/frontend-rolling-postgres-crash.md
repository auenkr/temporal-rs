# Committed signal recovery after PostgreSQL SIGKILL

[Focused Actions run 53000765120](https://github.com/auenkr/temporal-rs/actions/runs/53000765120) passed on 3efc5b3e1 from fa9002385 in one attempt. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53000765120/artifacts/18345911935) contains relay logs, per-trial WAL recovery lines, timings and ledgers. Select postgres_crash alone in Frontend rolling network. The [clean restart](frontend-rolling-postgres.md) remains a separate mode.

In each trial the replacement Frontend confirmed signal event 3 before the relay reset the original response. After Unavailable, the fixture read the exact request ID and next event ID 4 in PostgreSQL. It verified the Actions PostgreSQL 17.5 container and postgres PID 1, sent SIGKILL and checked exit 137 with OOMKilled false. After a 17-second hold it required TCP connection refusal. Restart reused the same container and named data volume. The new postmaster start time and fresh automatic recovery, redo start and redo completion logs confirmed WAL recovery.

Direct SQL reads after recovery and after retry still found exactly one matching request row and next event ID 4. The replacement Frontend read event 3 again before retrying. The relay saw exactly two sends to opposite Frontend ports with unchanged workflow, run and request IDs. All eight workflows completed with one signal at event 3, one timer start and fire, one completion and the expected workflow result. Temporal processes stayed live.

| History | Frontend path | Restart to SQL (ms) | Full interval (s) | Retry acknowledgement (ms) |
| --- | --- | ---: | ---: | ---: |
| Go | Go to Go, forward | 325.059 | 19.595 | 12.823 |
| Go | Go to Rust | 325.913 | 17.675 | 11.811 |
| Go | Rust to Go | 315.056 | 17.664 | 11.090 |
| Go | Go to Go, reverse | 323.404 | 17.705 | 13.980 |
| Rust | Go to Go, forward | 319.353 | 17.580 | 11.167 |
| Rust | Go to Rust | 325.852 | 17.591 | 11.615 |
| Rust | Rust to Go | 324.799 | 17.589 | 12.095 |
| Rust | Go to Go, reverse | 318.452 | 17.586 | 11.160 |

Restart to SQL includes Docker start, mount inspection and the first successful validation query with 100 ms polling. The full interval includes pre-crash checks, the hold, recovery, log checks and the History reread. Retry timing starts at relay arrival and ends at SDK acknowledgement. Each arm used fresh databases, one pending workflow and 5 ms delay per relay direction on a single runner. These samples establish process-crash recovery with intact storage. They do not measure power loss, disk failure, sustained load or retries while SQL is unavailable.
