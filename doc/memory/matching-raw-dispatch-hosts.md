# Raw workflow dispatch across separate Matching owners

[Focused Evals 52977153760](https://github.com/auenkr/temporal-rs/actions/runs/52977153760) passed at cb3782401 with Go 6f1263af4e13f70502187053004d4680d582e043. Artifact evals 18334414874 contains the reports and logs. Select matching_hosts, matching_dispatch_raw=true, auto services and one iteration. The [single-process fixture](matching-raw-dispatch.md) remains selectable through matching_dispatch.

Each arm runs two distinct Matching processes on one runner with PostgreSQL and Go Frontend, History and Worker. The harness checks the peer executable, verifies two hosts in Frontend and History, and requires both Matching resolvers to agree on root at 7235 and child 1 at 7335. Only root receives writes. Before each poll, OnlyIfLoaded must find one root task on the primary and reject the root on the peer. After a forwarded poll, it must find child 1 with zero backlog on the peer and reject that partition on the primary.

| Root / child | Legacy PIDs | Byte-batch PIDs |
| --- | --- | --- |
| Go / Go | 18841 / 19008 | 21141 / 21314 |
| Rust / Go | 19414 / 19572 | 21734 / 21895 |
| Go / Rust | 19952 / 20121 | 22313 / 22480 |
| Rust / Rust | 20531 / 20700 | 22914 / 23072 |

Two fresh namespaces per arm map Keyword01 to distinct Blue and Green aliases. Each receives one direct and one forwarded task on separate queues. All 32 workflows completed on attempt one with started event 3. The eight direct byte-batch polls returned three RawHistory events and the original physical payload, checked with protobuf equality. The eight direct legacy and 16 forwarded polls returned three History events, the namespace's sole expected alias, Keyword type and exact workflow-specific value. No runtime difference surfaced.

This checks gRPC delivery across processes, including both mixed directions. Protobuf payload equality does not measure wire serialization or zero-copy behavior. Membership remained stable during dispatch.
