# Standby inserts and physical retention after restore takeover

Manual worker-restore-live.yml path `lag-drain` extends c8fd3cb4e. [Actions 52649968782](https://github.com/auenkr/temporal-rs/actions/runs/52649968782/job/162932565833) passed at 6833dcfb4 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18200029417](https://github.com/auenkr/temporal-rs/actions/runs/52649968782/artifacts/18200029417) contains go-go, go and rust lifecycle logs. Each arm used fresh disposable PostgreSQL stores, Go History, Frontend and Matching, and the existing scoped Worker guards. No cleanup settings changed.

Transactional triggers recorded committed inserts before polling. Each database's frozen set includes only target workflow transfers, visibility tasks and Matching rows decoded for the three exact runs. Samples compare table, full row key including shard or queue partition and pass where applicable, and protobuf bytes. Each retained sequence number maps to a logged insert. The set excludes subsequent workflow close and cleanup tasks.

All arms recorded seven active inserts per category. Standby recorded six workflow transfers, six visibility tasks and zero Matching rows. For transport-2, standby had one seed transfer and visibility upsert and one successor transfer and upsert. There was no standby success during the original Worker attempt under lag.

| Worker order | Active Matching retained before polling | At close | 15 s | 30 s | 60 s | 90 s | Standby transfers at 30 s | At 60 s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Go to Go | 7 | 4 | 3 | 3 | 3 | 3 | 5 | 0 |
| Go to Rust | 7 | 6 | 3 | 3 | 3 | 3 | 5 | 0 |
| Rust to Go | 7 | 6 | 2 | 2 | 2 | 2 | 6 | 0 |

Time zero follows confirmed completion and visibility convergence. Active transfers and both visibility sets were empty by the 30-second sample. All tracked standby rows were gone by 60 seconds. Active Matching did not fully drain. At 90 seconds the Go control retained successor rows 22, 25 and 28. Go to Rust retained seed 9, original 19 and successor 25. Rust to Go retained seed 9 and original 18. The small differences do not establish an implementation-specific cleanup delay.

The three successful polls in each arm returned distinct runs. Their public histories had exactly five events including one workflow task start and one completion. Additional active polls with ten-second deadlines at 0, 30 and 60 seconds returned no workflow tasks in all nine probes. At 90 seconds both databases still had each completed current run with next event ID 6. Retained rows therefore did not yield observed duplicate delivery. The probes are intermittent, do not cover every partition individually, and may themselves advance cleanup. The test does not establish when the remaining rows disappear or why they persist.
