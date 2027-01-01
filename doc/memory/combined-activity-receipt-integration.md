# Seventh integration with delayed activity replication and scheduler history receipts

`wip/combined-8be8b927b` starts at `8be8b927ba229a628770e78a851cace3889e92a4` and carries the sixth integration evidence from `d5b1aa20b`. The tested candidate is `01f3ed93c48fb72d6af09e1b7ad6e984aa5d6b27`, tree `cfaeef580a2b513ed4e86ec8393c94adf275ba30`. Keep new evidence separate.

Apply incremental source ranges because earlier integrations used patches. The endpoints have verified ancestry. The focused runs below passed on their own branches. The Frontend runs used separate drivers pinned to `bddf28fe1` and `bb9634ef6`.

| Area | Source range | Focused Actions runs |
| --- | --- | --- |
| Replication | `163808f5f..b847cedb3` | [completed activities](https://github.com/auenkr/temporal-rs/actions/runs/53067140253), [retry](https://github.com/auenkr/temporal-rs/actions/runs/53068192464), [parallel pair](https://github.com/auenkr/temporal-rs/actions/runs/53069240362) |
| Scheduler | `fb0d52875..e43435c4c` | [pagination](https://github.com/auenkr/temporal-rs/actions/runs/53063766165), [history receipts](https://github.com/auenkr/temporal-rs/actions/runs/53067163428) |
| SQL | `5b55740a0..b7fd5ff18` | [worker loss](https://github.com/auenkr/temporal-rs/actions/runs/53066996261), [second store](https://github.com/auenkr/temporal-rs/actions/runs/53067843929), [History crash](https://github.com/auenkr/temporal-rs/actions/runs/53068964328), [second store](https://github.com/auenkr/temporal-rs/actions/runs/53069691860) |
| Frontend | `d7942a6e8..3ea0e2c1e` | [two partitions](https://github.com/auenkr/temporal-rs/actions/runs/53066622133), [half drain](https://github.com/auenkr/temporal-rs/actions/runs/53067807776) |
| Matching | `0c77703d4..531d22940` | [weighted cleanup](https://github.com/auenkr/temporal-rs/actions/runs/53066972136) |
| Archival | `6e5a58ac6..c891c63a0` | [final verification unavailable](https://github.com/auenkr/temporal-rs/actions/runs/53066937544) |
| Visibility | `cae8a1a6e..4077ae71e` and `210b5c1b3..78d2a0d92` | [DLQ replay](https://github.com/auenkr/temporal-rs/actions/runs/53065814608), [AdminService merge](https://github.com/auenkr/temporal-rs/actions/runs/53068115152) |
| Planned rollback | `25c91710a..c1e9d589d` | [queued cancel](https://github.com/auenkr/temporal-rs/actions/runs/53066324750), [expiry](https://github.com/auenkr/temporal-rs/actions/runs/53067470800), [schedule-to-start](https://github.com/auenkr/temporal-rs/actions/runs/53068647179), [start-to-close](https://github.com/auenkr/temporal-rs/actions/runs/53070121310) |

Skip the visibility sync merge `210b5c1b3` itself. It pulled in older main and unrelated branch history. The two patches reproduce the requested visibility fixtures without those changes. Planned rollback adds only a manual workflow update, queued-cancel config, testdata overlay and notes. No seed or migration prototypes were imported from that branch. Preserve the relocated S3 testdata path, SQL isolation checks and existing dispatch options. Matching adds weighted cleanup alongside the scheduler receipt matrix. Scheduler reconstruction stays behind `eval-scheduler-chain` and the committed fixture. CI and workflow defaults are unchanged.

[First preflight](https://github.com/auenkr/temporal-rs/actions/runs/53071905910) passed Clippy, Go vet and tests but found five Rust files needing formatting. Applying its artifact reproduced the exact runner tree. [Final preflight](https://github.com/auenkr/temporal-rs/actions/runs/53072735070) checked out the candidate SHA, reproduced that tree and passed Go harness formatting, vet and tests, Rust formatting and strict locked workspace Clippy across all targets.

The standard matrix does not rerun the specialized manual probes. The parallel activity case covers two distinct first-attempt starts with results before the next workflow task. Larger groups and other interleavings remain unverified. Graceful Frontend handoffs do not establish delivery guarantees under overlapping owners or crashes.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53073390645) passed on attempt one and was the sole run for the tested SHA at verification. Workspace checks, both builds, baseline and seven Rust combinations passed. The affected selector skipped as expected. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53073390645/job/164354479778) logged 23 reports with 22 passing scenarios each. Both binary artifacts and all eight lane outputs were nonempty, unexpired and tied to the tested SHA.
