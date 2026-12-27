# Reactivation retry across a receiver run boundary

Prepared on `t3/history-reactivation-run-change`; **not run**. Queue drain requested, so the preparation push skips CI. When authorized, trigger `history-options.yml` on this branch with a matching path change. The paired job selects only `rollover` here; other branches retain the normal and status comparisons. The mixed-ID workflow and scenario are unchanged.

Existing transport tests retry against a single open receiver. The mixed-ID race changes History processes, not receiver runs. Neither determines whether a lost acknowledgment can deliver twice across runs. Go's `SignalVersionReactivation` and Rust's `reset_versions.rs` address the workflow without a run ID. Both signal handlers check the selected run's request IDs before rejecting closed executions (`go/service/history/api/signalworkflow/api.go`, `rust/crates/temporal-history/src/engine/signal.rs`). These observations motivate the following expectations, not measured results.

The disposable proxy changes the passive receiver **before** closing the first TCP connection, then forwards the production client's automatic retry unmodified. Each revision uses a new sender pin and an unchanged replay. A–D are separate executions of the same workflow ID; replacement means termination and a new start, not Continue-As-New.

| Revision | First attempt | Retry expectation |
| --- | --- | --- |
| 31 | Drop before delivery, terminate A, start B | OK, one event on B only |
| 32 | Commit on B, terminate B, start C, lose reply | OK, one event each on B and C for the same ID |
| 33 | Drop before delivery, terminate C | NotFound, no event; start D only after observing the result |
| 34 | Commit on D, terminate D, lose reply | OK, duplicate on closed D, no extra event |

Require eight attempts, four sender receipts, unpinned envelopes, exact request links for successful forwards and no additional sends on unchanged updates. Check persisted pins, termination, complete signal attributes, database IDs and counts per run initially, after same-side restart and after Go takeover. Expected histories: A empty, B 31/32, C 32, D 34. The comparison does not imply cross-run exactly-once delivery or application-level handling by a deployment worker.
