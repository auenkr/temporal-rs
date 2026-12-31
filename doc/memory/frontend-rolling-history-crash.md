# Lost signal response and abrupt Rust History termination

[Focused Actions run 52987300825](https://github.com/auenkr/temporal-rs/actions/runs/52987300825) passed on 6a7b3c187 from f9328ba2e. [Artifact](https://github.com/auenkr/temporal-rs/actions/runs/52987300825/artifacts/18340766110) includes relay events, restart.json, timing summaries and server logs. Select history_crash alone in Frontend rolling network. The [graceful Go restart](frontend-rolling-history-restart.md) remains available separately.

Each trial started release Rust History on fresh PostgreSQL stores. The receiving Frontend read one committed release signal before the relay discarded the held response and reset the original connection. After the caller received Unavailable, the fixture verified the Rust executable, sent SIGKILL to its own History child and checked the reaped PID and kernel wait status. Recovery reused the same address after exit. Both Frontends had to agree on membership and the fixture verified the replacement executable and a new PID.

The receiving Frontend reread signal event 3 after recovery before retrying the same request. The relay recorded exactly two sends on opposite Frontend ports with identical workflow, run and request IDs. All eight histories completed with contiguous event IDs, one start, the same single signal, one timer started and fired, one completion and the expected result.

| Trial | Frontend route | History replacement | Killed PID | New PID |
| --- | --- | --- | ---: | ---: |
| a/go | Go to Go | Go | 35723 | 35896 |
| a/rust | Go to Rust | Go | 36190 | 36355 |
| b/rust | Rust to Go | Go | 36634 | 36828 |
| b/go | Go to Go | Go | 37108 | 37271 |
| c/go | Go to Go | Rust | 37552 | 37725 |
| c/rust | Go to Rust | Rust | 38010 | 38180 |
| d/rust | Rust to Go | Rust | 38469 | 38626 |
| d/go | Go to Go | Rust | 38932 | 39105 |

From the pre-kill check through the successful reread, Go replacements took 5.332–5.340 seconds and Rust replacements took 5.326–5.347 seconds. Retry arrival at the relay through client acknowledgement took 11.425–12.068 ms for Go History and 11.091–11.886 ms for Rust History.

The application worker started after retry to keep the run open. Both Frontends stayed live during the route change. Each isolated trial exercised one workflow on a single Actions runner with 5 ms of delay per relay direction. PostgreSQL remained online. Storage failure and recovery under sustained load are outside this result.
