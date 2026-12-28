# Schedule update replay across History replacement

[Actions 52232159047, job 161522226354](https://github.com/auenkr/temporal-rs/actions/runs/52232159047/job/161522226354) passed scheduler_update_handoff at 784652c7589f816e7974778e090f99c400f822c2 on top of 1910d258f. [Artifact 18025686831](https://github.com/auenkr/temporal-rs/actions/runs/52232159047/artifacts/18025686831) retains the eval results. Go was pinned to 6f1263af4e13f70502187053004d4680d582e043. Frontend, Matching and Worker stayed in Go. Each replacement verified the new History executable and opened a fresh direct scheduler channel. No runtime change was required.

| History owners in order | History PIDs | Target run ID | Fire → observed UTC on 2026-12-28 |
| --- | --- | --- | --- |
| Go → Go → Go | 30168 → 30269 → 30373 | 01a2bb2e-8d89-7f1b-803e-6f60f77bae08 | 05:45:20 → 05:45:31 |
| Go → Rust → Go | 30815 → 30887 → 31022 | 521d189b-34b5-40bb-94ca-a95088180df2 | 05:45:50 → 05:46:01 |
| Rust → Go → Rust | 31170 → 31256 → 31518 | 01a2bb2f-77e8-7d26-9bf6-48ee4e682519 | 05:46:20 → 05:46:31 |

The first owner committed a paused 15-minute replacement. The second replayed the successful request ID with changed notes and the stale token. The original notes, memo, update timestamp and token survived. A new ID with that token failed. Matching queries checked exact timestamps, exclusive start, inclusive end, empty and reversed ranges, and the 1,000-result cap.

The second owner reused the rejected ID without a token to activate one ten-second ALLOW_ALL action. After SQL showed consumption, the third owner replayed that update unchanged. Matching still returned offsets 10, 20 and 30 seconds with no budget remaining. After crossing the next boundary each schedule retained its run, token 3, update timestamp, zero budget and the same single recent action including target run ID. SQL counted one target before and after schedule deletion.

This covers one disposable schedule per sequence with clean replacement after commit and after consumption. It does not exercise an in-flight start, lost response, public routing or simultaneous owners. The original scheduler_update_times selector still runs without replacements.
