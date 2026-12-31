# Signal retry after temporary PostgreSQL unavailability

[Focused Actions 52997230405](https://github.com/auenkr/temporal-rs/actions/runs/52997230405) passed on a40ef8a28 from 501e45f97. [Artifacts](https://github.com/auenkr/temporal-rs/actions/runs/52997230405/artifacts/18343378603) include relay logs, restart.json, timing summaries and server logs. Select postgres_restart alone in Frontend rolling network. The graceful and abrupt History restart modes remain separate.

The relay held the original signal response until the replacement Frontend saw signal event 3. The original caller received Unavailable after the relay reset the connection. The test then stopped only the disposable Actions PostgreSQL 17.5 container, waited 17 seconds using the pool test helper, verified connection refusal on 127.0.0.1:5432 and restarted the same container. A fresh SQL connection had to see a newer pg_postmaster_start_time. Temporal services stayed running.

Before shutdown, after recovery and after retry, direct reads required one matching signals_requested_sets row and executions.next_event_id = 4 for the same workflow and run. The replacement Frontend reread event 3 before resending. The relay confirmed exactly two sends on opposite Frontend ports with identical request, workflow and run IDs. All eight completed histories had one start, one release signal at event 3, one timer started and fired, one completion and the expected workflow result.

| History | Frontend route | Outage through reread (s) | Retry acknowledgement (ms) |
| --- | --- | ---: | ---: |
| Go | Go to Go, forward | 20.794 | 11.989 |
| Go | Go to Rust | 18.863 | 11.407 |
| Go | Rust to Go | 18.804 | 11.450 |
| Go | Go to Go, reverse | 18.095 | 11.538 |
| Rust | Go to Go, forward | 18.419 | 12.979 |
| Rust | Go to Rust | 18.427 | 11.216 |
| Rust | Rust to Go | 18.130 | 11.149 |
| Rust | Go to Go, reverse | 18.290 | 11.205 |

The first interval starts before the initial SQL check and includes Docker stop, the 17-second hold, startup, SQL validation and the History reread. Retry timing starts at relay arrival and ends at SDK acknowledgement. The isolated runner adds 5 ms per relay direction. Each trial used fresh databases and one pending workflow, with application polling deferred until after retry. This measures clean PostgreSQL stop and restart with preserved storage. It does not establish crash recovery, retry behavior during the outage, or performance under concurrent load.
