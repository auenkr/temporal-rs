# Tenth integration with SQL refusal handling and Worker page recovery

`wip/combined-11c78763b` starts at `11c78763b478532e90dee92646872e935d01d95b` and carries ninth integration evidence from `ac49b8482`. Candidate `c5e2e6c84c2344dcefc974a74b442362e1b3548c` has tree `036dc67b5c8d131a9c5e9a25e0029c8f77fd4987`. This record stays separate.

## Source selection

Use incremental patches because earlier integrations already contain the left endpoints. The batch branch diverged at `e92c6f866` before the independent features were combined. Preserve the integrated gates, allow normal page prefetch when journaling is disabled and wait for a completed prefix before saving journal pages. Explicitly enable `batch-journal` in the transient workflow's server, unit and Clippy commands. Keep ECS independent. Supervisor changes are isolated fixtures and a guard update. Keep admission fencing, negative controls, the S3 overlay under testdata and both new manual scenario options. Exclude rollout evals pending runner verification, temporary triggers and unrelated branch history. Production defaults and CI selection are unchanged.

| Area | Source range | Focused source evidence |
| --- | --- | --- |
| SQL | `ef700a15d..3dc5b0997..26822d995` | [pool release](https://github.com/auenkr/temporal-rs/actions/runs/53082949202), [mixed MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53083916098), [mixed PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53084589717) |
| Worker batch | `e92c6f866..f55fff9c3..0b86f1eb3` | [save recovery](https://github.com/auenkr/temporal-rs/actions/runs/53083343922), [reconciliation](https://github.com/auenkr/temporal-rs/actions/runs/53085159291) |
| Supervisor | `02bd572ea..ba2a7e435` | [claim handoff](https://github.com/auenkr/temporal-rs/actions/runs/53085253204) |
| History | `37688b118..9c1036bed` | [selective ACK](https://github.com/auenkr/temporal-rs/actions/runs/53084916033) |
| Replication | `f288a5fe5..fe2e40982` | [three-run retry](https://github.com/auenkr/temporal-rs/actions/runs/53085830087) |
| Archival | `c28f94c92..e104f44e5` | [conflicting part](https://github.com/auenkr/temporal-rs/actions/runs/53083764907) |
| Scheduler | `8e9759b1e..49d8b5dbd` | [retry receipt](https://github.com/auenkr/temporal-rs/actions/runs/53080864279) |
| Visibility | `b68e97be6..fee29793e` | [lost AddTasks response](https://github.com/auenkr/temporal-rs/actions/runs/53082984381) |
| Frontend | `00b36cff6..da2321cca` | [activity FIFO driver pinned to 74545324d](https://github.com/auenkr/temporal-rs/actions/runs/53085831972) |
| Matching | `d837fd184..f5f934a93` | [cold keys](https://github.com/auenkr/temporal-rs/actions/runs/53080028700) |

## Merged verification

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53088095605) detected formatting drift in three files. Its patch reproduced the runner tree. [Final preflight](https://github.com/auenkr/temporal-rs/actions/runs/53089070900) checked out the exact SHA and reproduced the same tree. Go harness formatting, vet and tests, Rust formatting and strict locked workspace all-target Clippy passed. Additional Worker checks passed with default, journal only, ECS only and both features.

[Vendor verification](https://github.com/auenkr/temporal-rs/actions/runs/53089070900/job/164396151868) checked the crates.io SQLx core 0.8.6 archive against the previous lockfile SHA-256 `ee6798b1838b6a0f69c007c133b8df5866302197e404e8b6ee8ed3e3a5e68dc6`. Both MIT and Apache licenses matched byte for byte. Apart from the local note, only `src/pool/inner.rs` and `src/pool/mod.rs` differ. Both reviewed blobs were pinned. Normal acquisition and background dialing retain refusal backoff. Only new history branch transactions use immediate refusal on PostgreSQL and MySQL. SQLite and permit waits retain their existing behavior.

| Refusal check | Go 800 / 5000 ms budgets | Rust 800 / 5000 ms budgets |
| --- | --- | --- |
| [MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53089087649) | 497 / 500 ms | 342 / 290 ms |
| [PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53090084552) | 515 / 496 ms | 342 / 271 ms |

All eight calls returned Unavailable with live contexts and four History calls. The two isolated refusal checks used the merged candidate. The contention results above are source-branch evidence. These measurements cover explicit TCP refusal, not silent network loss or sustained pool starvation.

[Worker recovery](https://github.com/auenkr/temporal-rs/actions/runs/53089090883) passed quality and all 16 cases on attempt one with `ambiguous_evidence=true`. Coverage includes target and activity retries, competing outcomes, page saves before and after commit, boundaries at 1048575, 1048576 and 1048577 bytes, and both oversized reconciliation cases. All 16 Worker and two SQL artifacts were nonempty, unexpired and matched the candidate. Other specialized manual probes were not repeated on the combined branch.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53092234693) was the sole full run on this SHA and passed on attempt one. Workspace checks, both builds, baseline and seven Rust combinations passed. The affected selector skipped as expected. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53092234693/job/164415698365) logged 23 reports with 22 passing scenarios each. Both binary artifacts and all eight lane outputs were nonempty, unexpired and tied to the tested SHA.
