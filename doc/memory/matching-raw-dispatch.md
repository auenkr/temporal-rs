# Raw history in persisted workflow task dispatch

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 handles two RecordWorkflowTaskStarted wire formats in matching_engine.go. The legacy field 20 needs outgoing search attribute translation at task start. Field 21 contains byte batches for Frontend. A forwarding hop has already decoded these batches and must translate them before returning History. When a forwarded reply contains both fields, Go prefers processed History.

Select Evals matching_dispatch, matching_dispatch_raw=true, auto services and two iterations. The opt-in probe uses separate PostgreSQL databases for Go and Rust Matching in each format. Go Frontend and History stay fixed. Each task reaches backlog one on a single write partition. Direct Matching polls address root or child 1 on separate queues. Public Frontend polls would hide misplaced raw data by translating it themselves.

| History format | Direct root | Forwarded child |
| --- | --- | --- |
| Legacy raw | History, typed DispatchKeyword | History, typed DispatchKeyword |
| Byte batches | RawHistory, physical keyword field | History, typed DispatchKeyword |

[Control 52971665266](https://github.com/auenkr/temporal-rs/actions/runs/52971665266) at e993830ad passed both Go controls. Rust returned RawHistory in all four cases, differing in three. Tasks still completed. This was an internal response contract mismatch.

At 8e497891b Rust resolves missing forwarded workflow poll namespace names from the queue, translates legacy history with the shared namespace translator, and converts forwarded raw-only replies. Direct byte batches remain in RawHistory.

[Comparison 52974196414](https://github.com/auenkr/temporal-rs/actions/runs/52974196414) passed twice per case. All 16 deliveries matched workflow and run, attempt one, started event 3, three history events, expected field and value, and successful completion. [Focused checks 52975493318](https://github.com/auenkr/temporal-rs/actions/runs/52975493318) passed strict all-target Matching Clippy and three dispatch tests. Formatting preserved tree af2421bd5ee277592c1a96a0bdec4fa73c85694d. The first helper workflow had an unquoted YAML selector and started no jobs.

The two partitions share one Matching process. Cross-host forwarding and older peers emitting both history fields were outside the live comparison.
