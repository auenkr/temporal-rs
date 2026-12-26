# Matching child backlog transfers on MySQL 8.4

Branch `wip/m4-child-mysql` extends `8f2a6aeb` with the same Go pin `6f1263af4e13f70502187053004d4680d582e043`. Choose `build_mysql` in Evals with three iterations and auto services. The two matrix jobs run `build_child` and `build_fair` independently with disposable MySQL 8.4 services on `127.0.0.1:33306`. Other selections retain PostgreSQL. Each job installs the pinned Go MySQL v8 default and visibility schemas in separate database pairs for the control and candidate. The fixture restricts setup to the named Actions databases, including the negative control.

The SQL reader passes the queue name or binary key's hex text through a hex-encoded MySQL session variable. `LOCATE` selects the entire unique queue across `tasks` and `tasks_v2`. Compare full keys, store, ordered task levels and protobuf bytes before and after the owner change. Require both partitions, then poll partition 1 directly and verify each expected workflow and run on attempt one through SDK completion.

Read priority acknowledgments from `task_queues` and fair acknowledgments from subqueue zero in `task_queues_v2`. Check scalar task IDs for priority and lexicographic (pass, task ID) pairs for fairness. Both require zero reported backlog. Fairness also requires zero backlog on every subqueue and no physical rows above the acknowledged pair. Rows at or below the acknowledgment may remain until garbage collection. This comparison exercises sequential owners on one endpoint, without changing store mode mid-run.

Actions `51926589277` on `640fb4e3` passed both jobs on December 26, 2026. Priority job `160545857020` completed 75 tasks and fairness job `160545857310` completed 73. Each mode passed 36 durable partition checks with zero backlog. All 148 tasks retained their exact stored rows across replacement and completed on first delivery. No service mismatch was observed.

| Direction | Handoffs per mode | Priority root / child | Fair root / child |
| --- | ---: | ---: | ---: |
| Go → Go | 9 | 22 / 15 | 19 / 17 |
| Rust → Rust | 3 | 6 / 6 | 8 / 5 |
| Rust → Go | 3 | 5 / 8 | 5 / 7 |
| Go → Rust | 3 | 8 / 5 | 4 / 8 |
