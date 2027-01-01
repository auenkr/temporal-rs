# Eighth integration with buffered activity replication and History handoffs

`wip/combined-01f3ed93c` starts at `01f3ed93c48fb72d6af09e1b7ad6e984aa5d6b27` and carries the previous evidence from `a6304a705`. Candidate `2575cbd9a4a52e716e80741c6c3affa4ceb8b198` has tree `f9d9123aa3292ad7c7d33d161aab5917bebdbaf8`. Keep the new evidence on its own branch.

Each left endpoint is an ancestor of its right endpoint and was previously integrated by patch. Apply only these incremental changes. The focused runs below passed on the source lines. Frontend used a separate driver pinned to `a2b13968e`.

| Area | Range | Focused Actions evidence |
| --- | --- | --- |
| History | `dc22a8407..ff20310d2` | [LOW sender handoff](https://github.com/auenkr/temporal-rs/actions/runs/53071128938), [unacknowledged SyncHSM](https://github.com/auenkr/temporal-rs/actions/runs/53072558544) |
| Replication | `b847cedb3..23c1de9e0` | [split results](https://github.com/auenkr/temporal-rs/actions/runs/53071408164), [buffered results](https://github.com/auenkr/temporal-rs/actions/runs/53072444344), [signals](https://github.com/auenkr/temporal-rs/actions/runs/53073598308), [retry](https://github.com/auenkr/temporal-rs/actions/runs/53075383396) |
| Archival | `c891c63a0..14f93b025` | [baseline](https://github.com/auenkr/temporal-rs/actions/runs/53068741576), [History HEAD retry pacing](https://github.com/auenkr/temporal-rs/actions/runs/53072404713) |
| Scheduler | `e43435c4c..50ad8363c` | [failure, timeout and cancellation receipts](https://github.com/auenkr/temporal-rs/actions/runs/53070911187) |
| Visibility | `78d2a0d92..e7f8277c5` | [bounded AdminService merges](https://github.com/auenkr/temporal-rs/actions/runs/53072419560) |
| SQL | `b7fd5ff18..d269a3fc2` | [restart](https://github.com/auenkr/temporal-rs/actions/runs/53070851754), [second store](https://github.com/auenkr/temporal-rs/actions/runs/53071556979), [live](https://github.com/auenkr/temporal-rs/actions/runs/53072552919), [second store](https://github.com/auenkr/temporal-rs/actions/runs/53073273221), [starts](https://github.com/auenkr/temporal-rs/actions/runs/53074498233), [second store](https://github.com/auenkr/temporal-rs/actions/runs/53075385225) |
| Frontend | `3ea0e2c1e..880fd1d1b` | [partition counts and final events](https://github.com/auenkr/temporal-rs/actions/runs/53072377892) |
| Matching | `531d22940..8cb0f2c75` | [restore](https://github.com/auenkr/temporal-rs/actions/runs/53070218823), [eviction](https://github.com/auenkr/temporal-rs/actions/runs/53073409071) |
| Planned rollback | `c1e9d589d..41a56cc40` | [heartbeat](https://github.com/auenkr/temporal-rs/actions/runs/53071313062), [fixed owners](https://github.com/auenkr/temporal-rs/actions/runs/53072494759), [History swap](https://github.com/auenkr/temporal-rs/actions/runs/53074144567) |

Leave Worker supervisor and journal candidates pending separate combined verification. Planned rollback only updates the manual workflow, testdata overlay and notes. Keep the existing S3 overlay under testdata. The retry override applies to History HEAD probes only. Preserve disposable SQL container guards, scheduler feature gates and all previous manual controls. Add both Matching choices and the scheduler outcome choice to the integrated workflow. CI and dispatch defaults remain unchanged.

[First preflight](https://github.com/auenkr/temporal-rs/actions/runs/53076871436) passed strict Clippy, vet and tests but detected formatting changes in two Rust files and one Go file. The runner patch reproduced its exact tree. [Final preflight](https://github.com/auenkr/temporal-rs/actions/runs/53077917629) checked out the tested SHA and passed Go harness formatting, vet and tests, Rust formatting and locked workspace all-target Clippy with warnings denied.

The standard matrix does not repeat the focused manual probes. The Frontend fixture can move a partial checkpoint up to three deliveries when approximate counts lag. It requires exact counts at accepted snapshots. S3 used a loopback fixture. Equal-state SyncHSM replay does not prove exactly-once transport. Visibility tested graceful handoff between bounded jobs. Replication attempts beyond two remain unverified.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53078610560) passed on attempt one and was the only run on this SHA at verification. Workspace checks, both builds, baseline and seven Rust combinations passed. The affected selector skipped as expected. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53078610560/job/164375060187) logged 23 reports with 22 passing scenarios each. Both binaries and eight lane artifacts were nonempty, unexpired and tied to the tested SHA.
