# Same-token publication after staged sibling continuation

M2 `8c47d4de2` predates both lines. They diverge at `b601dc86d`: do not replace either entire import fixture or workflow with the other. Keep both sets of selectors and the shared gRPC stats import once. The sibling fix selects and validates the LCA parent in staged history. Its `0af2e9841` fixes Rust ownership of a branch ID, not workflow ownership. The independent `f7e1c24ea` rechecks current execution after acquiring the target lease; it applied cleanly as `6021e92f5` atop `d64523b3d`. Use only one copy.

Prior sibling coverage published once after sequential swaps. Prior concurrent publication had no sibling ancestry. In the existing sibling window, after v21 continuation replay, hold the first finalization inside its execution insert. Require a second independent client to send the same token while both results are outstanding, no execution or current row is visible and seven physical nodes are unchanged. Release the insert, require empty OK and exact duplicate AlreadyExists, then check the current row and node digest and retain cold reads of root, v11 and v21 on the other implementation.

Actions `52162861164` passed at `49bfed96089939cfd88407f0d7fc3c27adc5cb99`. All four jobs logged a nil winner error, `AlreadyExists: duplicate task, completing it`, unchanged seven nodes and the cold middle branch `(3,v1),(5,v11)` at lines 639, 648 and 688.

| Owner pair | Job |
| --- | --- |
| Go → Go | 161299639316 |
| Go → Rust | 161299639683 |
| Rust → Go | 161299639739 |
| Rust → Rust | 161299639842 |

This exercises absent-to-current publication, not replacement of a different current run, a third fork, or live Ringpop discovery. The outbound payload and SQL gate prove overlap, not the exact instant of the second server lookup.

M2: with `d64523b3d` and one lease recheck present, take `49bfed960` for the fixture. Three-fork `78313a4e1` inserts its staging block immediately before finalization and a separate workflow invocation above the sibling case. Preserve both: set `SIBLING_LEASE_IMPORT=true` only on the ordinary sibling invocation, never on `THIRD_FORK_IMPORT=true` (which also sets `SIBLING_IMPORT=true`). Keep the third fork on the ordinary commit path. Its bound change `719dd6891` is separate from the lease recheck. This run did not test the combined tree.

## Combined matrix

Base `6a887d725` includes the verified third fork, not pending stale-token work. `b729cd078` is the sole copy of `f7e1c24ea`. The combined fixture explicitly disables the opposite selector for each invocation and rejects a lease race on the third fork. Require the seven-node concurrent result and cold v11 read separately from the eight-node ordinary publication, four cold branches and `6|31|31` execution/current check.

Actions `52165842748` passed at `a9f73a99de280c4c9b29d7172cc16a9a9b6f2c7b`. Every job logged the seven-node lease race with OK and AlreadyExists (line 697), cold middle `(3,v1),(5,v11)` (748), and four cold branches with eight nodes (782).

| Owner pair | Job |
| --- | --- |
| Go → Go | 161309224412 |
| Rust → Go | 161309224635 |
| Go → Rust | 161309224703 |
| Rust → Rust | 161309224778 |

For M2 on `6a887d725`, add `b729cd078` only if the lease recheck is absent, then `736e4537` and `a9f73a99`. These replace the standalone sibling fixture picks `49bfed960` and `28644042a`; do not apply both sets. The two scenarios ran separately on the same binaries, not as a concurrent eight-node race. No stale-token or integrated M2 build claim.

## M2 integration

At 88fad9123 the import engine matches a9f73a99d. The combined fixture reuses importSent and the existing target lease recheck. [Run 52317410883](https://github.com/auenkr/temporal-rs/actions/runs/52317410883) logged passing service tests in all four owner pairs. Each observed seven unchanged nodes with one successful commit and one AlreadyExists, cold v11 reads, and a separate ordinary third-fork commit with eight nodes, four readable histories and SQL 6|31|31. The Rust formatting step passed. All four jobs ended red at the final Go formatting check. Diagnostic 52320853067 showed only v21 read indentation. The whitespace-only correction c3d44269a passed the same four-file [format check 52321001156](https://github.com/auenkr/temporal-rs/actions/runs/52321001156) at e7ca48610. No service rerun.
