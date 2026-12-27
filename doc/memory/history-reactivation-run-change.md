# Reactivation retry across a receiver run boundary

**Isolated comparison passed on Actions, 2026-12-27.** Run `52077136343`, job `161025024070`, at `4209577e607647c90d7c66ba39d3c5a025898051` used the unchanged `a682de24` eval with a named workflow step. Pinned Go ran first and passed before Rust started.

Integration on M2 `1b84961dc` adds `rollover` after `normal` and `faults` in the same options job, using separate databases and the same build. The six- and nine-caller concurrent scenarios and workflow are unchanged. No additional Actions run was dispatched for this integration delta.

Existing transport tests retry against a single open receiver. The mixed-ID race changes History processes, not receiver runs. Neither determines whether a lost acknowledgment can deliver twice across runs. Go's `SignalVersionReactivation` and Rust's `reset_versions.rs` address the workflow without a run ID. Both signal handlers check the selected run's request IDs before rejecting closed executions (`go/service/history/api/signalworkflow/api.go`, `rust/crates/temporal-history/src/engine/signal.rs`). These observations motivate the following expectations, not measured results.

The disposable proxy changes the passive receiver **before** closing the first TCP connection, then forwards the production client's automatic retry unmodified. Each revision uses a new sender pin and an unchanged replay. A–D are separate executions of the same workflow ID; replacement means termination and a new start, not Continue-As-New.

| Revision | First attempt | Observed retry on both implementations |
| --- | --- | --- |
| 31 | Drop before delivery, terminate A, start B | OK, one event on B only |
| 32 | Commit on B, terminate B, start C, lose reply | OK, one event each on B and C for the same ID |
| 33 | Drop before delivery, terminate C | NotFound, no event; start D only after observing the result |
| 34 | Commit on D, terminate D, lose reply | OK, duplicate on closed D, no extra event |

Each side recorded eight attempts, four sender receipts, unpinned envelopes, exact request links for successful forwards and no additional sends on unchanged updates. All six readbacks verified four persisted pins, termination, complete signal attributes, database IDs and counts: A empty, B 31/32, C 32, D 34. Go → Go → Go (22652 → 22767 → 22833) and Rust → Rust → Go (23008 → 23093 → 23136) matched throughout. No production change was needed.

The lost acknowledgment at revision 32 demonstrates that request-ID deduplication is per run, not cross-run exactly-once delivery. At 34 the already-recorded ID succeeded on the closed run without another event, unlike the fresh ID at 33. The passive fixture does not test deployment worker processing. Artifact `17963164612` (`history-options-client-retries`, three days), SHA-256 `184a469e002c5fd39d0051fd9b3066ff2ff8dad83675ec1bd6d7ddc7b53674b9`.
