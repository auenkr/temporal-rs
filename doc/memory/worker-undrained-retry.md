# Early heartbeat retries during graceful handoff

[Run 53085044260](https://github.com/auenkr/temporal-rs/actions/runs/53085044260) tested `b71899402fcd70324270a03070384365ca15d6f8` from `c68df5582` with Go `6f1263af4`. **All four test processes failed the strict deadline check twice.** The temporary job reported success because its shell took the status of `tee`. Use the [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53085044260/artifacts/18380478503) `live.log` files for the verdict. The reusable runner now enables `pipefail` and checks all four starts per arm. This wrapper correction was made after collection.

Each arm used fresh SQL databases, a random private queue, two rollback phases, and graceful PID replacements. Both controls kept all services Go. Mixed names give initial History then Matching. Both services switched language each phase. Each cell gives seconds **before** the committed deadline, with original transfer ID / distinct retry timer ID. Phase zero retained green at zero ramp and phase one removed the target.

| Arm | Phase zero | Phase one |
| --- | --- | --- |
| control | 140.667 (1048812 / 1048820) | 134.256 (2097237 / 2097245) |
| control_repeat | 140.629 (1048600 / 1048608) | 137.846 (2097280 / 2097349) |
| go_go | 140.380 (1048799 / 1048807) | 134.350 (2097215 / 2097223) |
| rust_go | 133.976 (1048600 / 1048608) | 140.346 (2097190 / 2097260) |

History went first in phase zero except in rust_go. Phase one reversed the order. In every case the stamp-zero activity transfer survived History exit. Incoming History dispatched the same transfer ID again before the SDK entered attempt two. Join by arm, run UUID and scheduled event 9 because task IDs repeat across databases. All eight SDK start times agree with the final History events. Each unrelated 55s heartbeat / 35s retry started 88–243 ms after its own deadline. Both green activities restored their own progress and all four eight-line routing traces agreed.

For example, control run `01a2cf68-c78f-7875-8b52-be835d511552` had SQL due `1798776233025281684` and timer visibility `1798776233026000000` in Unix nanoseconds. History exited by `1798776091220575458`. Transfer 1048812 was dispatched again at `1798776091351115863`. Go Matching recorded attempt two with that clock at `1798776092358193756`, followed by SDK entry `1798776092362245682`. All four control starts and both go_go companion starts have matching accepted transfer clocks. Rust Matching in rust_go lacks this probe, so those two joins establish dispatch and timing only. Copies sharing a clock cannot be distinguished.

The timing of the swap exposes real early starts in pinned Go as well as mixed services. The 8s heartbeat expires while the original transfer can still be replayed, and the default stamp remains zero during the 142s backoff. This agrees with [History retry eligibility](history-retry-deadline-parity.md). Keep the original [drained handoff](worker-planned-transition.md) for the independent recovery check. No Rust-specific fix or default change is supported.

To reproduce on an isolated Actions runner, use the planned-transition build with `python3 evals/scripts/activity-dispatch.py instrument` before compilation in the disposable checkout. Run `bash scripts/planned-undrained.sh` from `evals/` in the verification step. Retain artifact upload on failure. The opt-in `PLANNED_UNDRAINED` flag skips only the pre-handoff drain in the combined scenario. The test records early completion and checks the final event against the SQL-confirmed deadline with a nonfatal error so the unrelated retry and next phase can finish.

## Verifying the corrected runner at 7f35908a40fe951c0b307ee1346a42199ed11e3d

Two independent public Actions jobs used unchanged eval and Rust trees. Both temporary triggers were removed immediately. The negative ran once on its disposable branch with an explicit commit marker. Neither workflow retains push activation.

* [Undrained 53087720994](https://github.com/auenkr/temporal-rs/actions/runs/53087720994) at `1708fd1c5d9ff3c2d9b41eeb68721ee7d12654dc` **failed as intended**. The shell trace shows `failed=1` after each test pipeline through `tee`. Every arm still produced four start records and eight routing rows. All trace comparisons agreed. The script exited 1, the verification step and job failed, and the [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53087720994/artifacts/18382041037) uploaded successfully. The disposable branch was restored at `2a290f0555b9f932cc1a0fc244d5a06db189786e`.
* [Drained 53087566993](https://github.com/auenkr/temporal-rs/actions/runs/53087566993) at `5a8c00010d65f33d735acdafd9004e63fb6d5352` **passed** with Bash pipeline failure propagation. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53087566993/artifacts/18380909878) records five passing test processes, ten pre-handoff drains and twenty retry dispatches. In control run `01a2cf90-0afb-7e84-aa7a-953143063f19`, timer 1048807 was due at `1798778806282097133` ns and dispatched at `1798778806284762341` ns. The positive control checks recovery and queue drain. The detailed SDK and final History start offsets below come from the negative probe only.

The negative skips waiting for cleanup. Cleanup can still happen naturally. Each cell shows the original transfer at History exit and the signed start offset from the persisted deadline.

| Arm | Phase zero | Phase one |
| --- | --- | --- |
| control | 1048867, −140.688 s | 2097288, −137.897 s |
| control_repeat | 1048613, −140.770 s | 2097229, −134.329 s |
| go_go | 1048613, −140.455 s | absent, +51.817 ms |
| rust_go | 1048600, −137.226 s | absent, +55.859 ms |

Both absent rows were already gone at the first scheduled snapshot. Their retry dispatches used timers 2097288 and 2097205 respectively. All eight staggered unrelated starts were 45–151 ms after their deadlines. The six early starts include every all-Go companion. This strengthens the link to transfer cleanup timing across implementations. Production defaults remain unchanged.
