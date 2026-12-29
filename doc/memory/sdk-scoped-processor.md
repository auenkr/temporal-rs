# Scoped Rust parent-close processor feasibility

**Stock automatic delivery remains blocked.** The provider owner confirmed that [Global::isolated](../../rust/crates/temporal-worker/src/global.rs) requires a dedicated nonempty evals- namespace and checks the plan namespace. Both History implementations dispatch to temporal-system. The stock Rust Worker cannot poll that namespace through this activation path. No service, activation guard, dynamic setting or production queue was changed.

## Supplemental comparison

[Actions 52533001537, job 162531022757](https://github.com/auenkr/temporal-rs/actions/runs/52533001537/job/162531022757) passed at `8544b0a39e4fe5b62d574cd1bb89b89bf61f204a` on base `a157d13a1`. The [manual workflow](../../.github/workflows/temporal-sdk-scoped-processor.yml) verified the digest and revisions of [retained Go Worker evidence](sdk-parent-close-threshold.md) from run 52530823545, artifact 18149605705, and compared the outcome ledgers by direction. No Go Worker baseline was rerun. The manual comparison depends on that archive remaining available.

Each disposable PostgreSQL arm kept Go Frontend and Matching and one scoped Rust system Worker. The launcher passed only the dedicated global eval namespace to the Worker, checked the process environment for that exact scope and absence of batch scope, and verified executable paths and stable peers across one History replacement. After all eleven children signaled readiness and the parent completed, History created the real system workflow. Its task remained scheduled. The [SDK fixture](../../evals/cmd/sdk-canary/scoped_processor.go) verified the exact parent, three child IDs and runs, namespace and policies, then used SignalWithStart to submit the original payload to a distinct processor workflow in the dedicated eval namespace.

| History | Pending system run | Scoped processor run | Rust PID |
| --- | --- | --- | --- |
| Go → Rust | b7011cdc-c9f1-4e39-9918-a64ba7af16b7 | 06f88765-99a4-4baf-ab0e-27974c721b32 | 26385 |
| Rust → Go | 3a73c32b-3b2b-48c8-9274-085a628449fb | c36c751f-a0a0-419f-9aad-4da6812271a1 | 26980 |

The [SQL checker](../../evals/cmd/check-canary-sql/processor.go) matched both processor histories to public reads. Both original system histories stayed at three events with no task pickup. Both scoped histories completed with 12 events, matching signal payloads, one scheduled and completed activity on attempt one and Rust workflow and activity identities bound to the observed PID and namespace. Two children terminated, one canceled and eight abandoned children per arm survived until released. All 24 application histories replayed and passed SQL reconciliation. The 48 open snapshots and 24 closed pointers yielded 264 rejection controls.

[Supplemental artifact 18150800547](https://github.com/auenkr/temporal-rs/actions/runs/52533001537/artifacts/18150800547) has seven-day retention and SHA-256 `9415d3a329458eccb869615888c51a2ce32166342ff4c2d165db62fe5b73c5c1`. Keep this evidence separate from automatic Go delivery. The fixture relies on disposable databases that are discarded with the unconsumed source tasks. It is unsuitable for persistent clusters or live delivery. No remote forwarding, duplicate consumption or processor failover was tested.
