# Cross-language takeover before the first restore page completes

Manual worker-restore-live.yml path `lag-takeover` extends 2b7125120. Both directions used pinned Go 6f1263af4e13f70502187053004d4680d582e043 with disposable PostgreSQL, scoped Go registration, explicit Rust discovery and the standby peer registry hold. Stock guards are unchanged.

* Rust to Go passed in [52642928138](https://github.com/auenkr/temporal-rs/actions/runs/52642928138) at 6d8112d38, artifact 18197790156. Rust PID 23240 was killed and Go PID 23427 resumed restore 443a042e-c204-497c-a6f4-a0e1067f5d52.
* That run failed overall on the Go to Rust ingress check. Active History also lagged at startup. Its first request was rejected at version 0 before the first success. The revised check accounts for active rejections only for the same first run, exact version mismatch and before its first success. Successful tuple counts remain exact.
* Go to Rust passed in [52644985132](https://github.com/auenkr/temporal-rs/actions/runs/52644985132/job/162915863948) at 74b370097, artifact 18197631471. Go PID 21169 was killed and Rust PID 21346 resumed restore 3dd9120a-c208-4509-85c8-0b51b6b5441e. Only this direction ran after the assertion change. Manual dispatch restores both.

Both passing arms held the standby registry at version 0 over persisted version 1. After one active success, repeated standby failures and a fresh SQL heartbeat, SIGKILL interrupted attempt one. The replacement retried the same execution under lag and persisted a fresh heartbeat on schedule 5 attempt two with the same start time, zero processed and no token. History confirmed heartbeat timeout. The artifacts retain lag.pb and lag-successor.pb.

The first active refresh succeeded once per attempt because the page had not advanced. Active therefore logged four successes for three executions. Standby logged 19 requests, 16 version rejections for that run and three distinct successes. After release the same activity advanced to one of three with a 170-byte token and completed with three processed, zero skipped. Both clusters converged to identical COMPLETED version 2 records. Over ten seconds the original closed run stayed at 18 events with zero SQL activity rows and unchanged receiver counts.

The replay is observable at the Admin handler. The fixture does not count downstream regenerated tasks or guarantee exactly-once effects. Retry totals are observations. This tests a settled partial page during forced cache lag, not a lost reply during an outstanding successful RPC.
