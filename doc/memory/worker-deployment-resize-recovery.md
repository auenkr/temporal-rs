# Capacity after stale resize rejection

The simulated capacity stayed below the plan through two steady polls and a successful periodic validation. Only a new scaling decision issued a write. Both controllers use the stored planned count for this algorithm. The provider file is observed independently by the driver and is never supplied as a count to the algorithm.

Use the net delta after `6371e61ea` on `wip/dec30-resize-recovery`. Select only `resize_recovery` in the manual deployment-provision-live workflow. This extends the [stale retry comparison](worker-deployment-resize-drift.md), preserving its separate control. [Actions 52657343872](https://github.com/auenkr/temporal-rs/actions/runs/52657343872) passed at `8ef120a4d` against pinned Go `6f1263af4e13f70502187053004d4680d582e043`.

| Poll | Simulated demand | Desired | Observed | Validation | Provider writes this poll |
| --- | --- | --- | --- | --- | --- |
| 3 | Arrival and processing 2, no backlog | 2 | 1 | Success | 0 |
| 4 | Same | 2 | 1 | Fresh success | 0 |
| 5 | Arrival 100, processing 2, backlog 1000 | 4 | 4 | Success | 1 |

Both jobs used the Rust bootstrap. The [Go control](https://github.com/auenkr/temporal-rs/actions/runs/52657343872/job/162956882096) used Go for all five polls ([artifact 18203551963](https://github.com/auenkr/temporal-rs/actions/runs/52657343872/artifacts/18203551963)). The [mixed job](https://github.com/auenkr/temporal-rs/actions/runs/52657343872/job/162956882482) interrupted Go then Rust, retried on Rust then Go, and ran polls 3–5 on Rust in run `0be21ce5-bc4e-47b0-bc62-2df894cb53c8` ([artifact 18201874252](https://github.com/auenkr/temporal-rs/actions/runs/52657343872/artifacts/18201874252)). The recovery files match.

An unchanged group upsert continued the workflow after the second rejection. No update intervened between the three measured polls. The fixture used a 40-second next interval before recovery and 30 seconds between recovery polls. ValidateSpec ran between polls 3 and 4 and advanced the validation timestamp. The spec and conflict token stayed unchanged. Both steady polls preserved capacity file identity, modification time and contents. History scheduled just one resize in this run, after poll 5. Its first attempt wrote 1 → 4 because the upward step of two applied to the plan of two. A final Go reader recovered 4/4 after continuation. Both SDKs replayed all four closed histories per job.

This bounds the finding to a private file-backed worker set and fixed rate-based settings. It does not establish indefinite behavior or recovery with real provider feedback. No stock activation or startup guard changed.
