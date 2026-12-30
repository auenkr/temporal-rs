# Acknowledged restore rows across active Matching replacement

Manual worker-restore-live.yml path `matching-replace` extends bd51aac15. [Actions 52658777720](https://github.com/auenkr/temporal-rs/actions/runs/52658777720/job/162961601570) passed at b03fba0fd against pinned Go 6f1263af4e13f70502187053004d4680d582e043. [Artifact 18203173418](https://github.com/auenkr/temporal-rs/actions/runs/52658777720/artifacts/18203173418) has go and rust directories named for the Matching successor. Run 52658130558 stopped at a runner source selector before live work. The earlier ack branch was restored to the bd51aac15 tree at c44948c12 after an accidental fixture push. Use the net change from bd51aac15 on wip/dec30-restore-matching-replace.

Both arms used the same Go to Rust restore Worker replacement under forced standby cache lag. Active Go Matching ran in its own process. After three distinct completed runs, twelve concurrent bounded public polls and 120 seconds idle, all seven tracked active V1 rows were covered by persisted ack. The exact remaining rows were sampled by physical partition and payload before SIGKILL, offline, after successor readiness and twelve more bounded polls, and after enqueueing 32 fresh workflows.

| Matching replacement | PIDs | Retained before, offline, after polls, after enqueue | After consumption through 75 s |
| --- | --- | --- | --- |
| Go to Go | 20204 to 23465 | 3, 3, 3, 3 | 0 |
| Go to Rust | 24974 to 28132 | 4, 4, 4, 4 | 0 |

Go control residuals were partition 2 task 2 at ack 2 and partition 1 tasks 3 and 4 at ack 4. Rust successor inherited partition 1 tasks 2 and 3 at ack 3 plus partitions 2 and 3 task 2 at ack 2. All showed zero approximate backlog. The different counts preceded replacement.

Both binaries were verified by PID. The persisted ack never regressed at the samples. All affected partitions received fresh traffic and advanced from range 1 to 2. At 75 seconds Go partitions 1 and 2 had acks 100014 and 100005. Rust partitions 1, 2 and 3 had 100009, 100003 and 100010. Both successors completed 32 distinct fresh tasks, returned no stale tasks or extra final delivery, and preserved the three closed current runs with next event ID 6 on both clusters.

No Matching runtime, stock guard, deletion setting or forced cleanup changed. Cleanup after fresh consumption is an observation for the original seven inserts, not a guarantee about later rows. Checks cover V1 subqueue zero, a single active Matching process and bounded polling. They do not cover fair queues or simultaneous owners.
