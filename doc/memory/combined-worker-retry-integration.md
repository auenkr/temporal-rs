# Ninth integration with independent Worker features and workflow retry replication

`wip/combined-2575cbd9a` starts at `2575cbd9a4a52e716e80741c6c3affa4ceb8b198` and carries the eighth integration evidence from `4a9091ac0`. The tested candidate is `11c78763b478532e90dee92646872e935d01d95b`, tree `04a7532204d039217c68142de754342d4cb3b299`. Keep this evidence separate.

Each range has verified ancestry. Previous integrations used patches, so take only incremental differences. The Worker branch forked at `8be8b927b`. Its only overlapping path with subsequent main changes was the lockfile. Retain the S3 dependency and add only the existing reqwest and SQLx packages to the Worker dependency list. Do not reapply the component branches. The source checks below passed before integration.

| Area | Source range | Focused Actions evidence |
| --- | --- | --- |
| Combined Worker | `8be8b927b..02bd572ea` | [19 jobs on 69aee0064](https://github.com/auenkr/temporal-rs/actions/runs/53079735842) |
| History | `ff20310d2..37688b118` | [simultaneous ACK loss](https://github.com/auenkr/temporal-rs/actions/runs/53077681760) |
| Replication | `23c1de9e0..f288a5fe5` | [delayed workflow retry](https://github.com/auenkr/temporal-rs/actions/runs/53080226636) |
| Archival | `14f93b025..c28f94c92` | [S3 verification GET exhaustion](https://github.com/auenkr/temporal-rs/actions/runs/53078667957) |
| Scheduler | `50ad8363c..8e9759b1e` | [continue-as-new receipt](https://github.com/auenkr/temporal-rs/actions/runs/53075454493) |
| Visibility | `e7f8277c5..b68e97be6` | [merge replacement](https://github.com/auenkr/temporal-rs/actions/runs/53077884059) |
| Frontend | `880fd1d1b..00b36cff6` | [FIFO gap driver pinned to 72bc8e46e](https://github.com/auenkr/temporal-rs/actions/runs/53079754635) |
| Matching | `8cb0f2c75..d837fd184` | [sketch load](https://github.com/auenkr/temporal-rs/actions/runs/53076816065) |
| Planned rollback | `41a56cc40..eed395375` | [sequential History and Matching swaps](https://github.com/auenkr/temporal-rs/actions/runs/53076489075) |
| SQL evals only | `d269a3fc2..ef700a15d` | [MySQL](https://github.com/auenkr/temporal-rs/actions/runs/53076341092) and [PostgreSQL](https://github.com/auenkr/temporal-rs/actions/runs/53077034389) |

Worker source matches `02bd572eac851241d2c0201b5e5616b1a853ea43`. Keep `batch-journal` and `ecs-loopback-eval` independently opt-in. Keep admission fencing, negative controls and the manual workflows. The temporary Worker matrix is absent. The pinned membership producer stays in a separate disposable checkout. Planned rollback adds only its manual workflow, overlay and notes. Preserve the scheduler feature guard, both new scenario choices, the S3 testdata location and existing SQL isolation checks. No CI or dispatch defaults changed.

The SQL range contains only harness tracing, its manual options and evidence. Defer vendored SQLx pending contention review. During the sampled outages Go History returned early enough for Frontend retries while Rust consumed the request deadline. Stable-ID retries recovered a single run in both cases. This integration leaves the timing difference unresolved. Longer replicated retry chains and arbitrary concurrent Worker crashes remain unverified. Standard CI does not repeat the specialized source-branch probes.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53082961193) found formatting drift in six Rust files and a collapsible nested condition. Apply the runner patch and combine the delayed retry guard without changing the policy, attempt or linkage predicates. [Final preflight](https://github.com/auenkr/temporal-rs/actions/runs/53083604285) checked out the exact candidate and reproduced its tree. Go harness formatting, vet and tests, Rust formatting and strict locked all-target workspace Clippy passed. Four additional strict all-target Worker checks passed with defaults, journal only, ECS only and both features.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53084520042) passed on attempt one and was the only run on this SHA at verification. Workspace checks, both builds, baseline and seven Rust combinations passed. The affected selector skipped as expected. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53084520042/job/164391061448) logged 23 reports with 22 passing scenarios each. Both binaries and eight lane artifacts were nonempty, unexpired and tied to the tested SHA.
