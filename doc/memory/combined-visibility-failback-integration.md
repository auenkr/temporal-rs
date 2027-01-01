# Visibility and failback integration

`wip/combined-dc2dadf55` starts at `dc2dadf5541ed1e933f6a31993ab2cc712e882f9`.
Tested commit `04196c8bdcdf11b59ee4f5e84ddb48b212da3ae8` has tree
`be616f6b5654cb8ceb26dedc2cbc9bb3eed210ee`. Commit ac4afcc4c includes the
[previous evidence](combined-archival-recovery-integration.md).

All nine ranges were included. Each base and focused source was verified as
an ancestor of its tip. The reset driver 04b2a08bb checked out 69cbf926d.
The following focused runs succeeded on the source branches.

| Area | Range | Actions |
| --- | --- | --- |
| Archival | b15294a0a..8314b5a62 | [Heartbeat](https://github.com/auenkr/temporal-rs/actions/runs/53053921859), [direct](https://github.com/auenkr/temporal-rs/actions/runs/53054886415) |
| Scheduler | c8c42bfa4..aa06a305b | [Claim](https://github.com/auenkr/temporal-rs/actions/runs/53052600768) |
| Visibility | 16aac5074..68e11cb19 | [Dual](https://github.com/auenkr/temporal-rs/actions/runs/53053467149), [lifecycle](https://github.com/auenkr/temporal-rs/actions/runs/53053467213) |
| SQL | b880fd243..55b8661c7 | [Listing](https://github.com/auenkr/temporal-rs/actions/runs/53054696180) |
| Migration | de91a65ea..f40556e91 | [Conflict](https://github.com/auenkr/temporal-rs/actions/runs/53054707622) |
| Matching | f960ebbe3..2fe6d2ecc | [Receipts](https://github.com/auenkr/temporal-rs/actions/runs/53051884741) |
| Replication | 779ed5ce1..1b60a19f9 | [Readiness](https://github.com/auenkr/temporal-rs/actions/runs/53055080933) |
| Reset | c87044ae6..094d265c4 | [Recovery](https://github.com/auenkr/temporal-rs/actions/runs/53054657242) |
| Resize | 057b1175e..5cec8f3b3 | [Promotion](https://github.com/auenkr/temporal-rs/actions/runs/53052941606) |

Excluded the failing immediate cancellation probe b91d618ca, later prototypes
and unrelated histories. Reverse readiness is a read-only fixture observation
and does not repair skipped tasks. The relay keeps the existing loss controls.
The MySQL migration selector rejects child and reverse modes and requires the
isolated Actions endpoint and database pair. Scheduler reconciliation remains
eval-only. History requires explicit Elasticsearch injection and dual writing
defaults off. CI matrix, cache actions and reuse scripts are unchanged.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53056491559)
reported Go module updates during package discovery. The three S3 Go overlays
belong to different host packages. Moving them unchanged under `evals/s3direct/testdata`
and `evals/s3heartbeat/testdata` and updating the workflows resolved discovery
without changing dependencies. Focused S3 runs preceded this move. The final
commit also applies runner rustfmt to two scheduler files. [Exact preflight](https://github.com/auenkr/temporal-rs/actions/runs/53056973768)
passed Go formatting, vet and tests, Rust formatting and strict locked workspace
Clippy across all targets.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53057708186) passed
on attempt one, the sole run for this SHA at verification. Workspace checks,
both builds and all eight lanes passed. The affected selector skipped as expected.
The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53057708186/job/164304903485)
confirmed 23 reports with 22 passing scenarios each. All ten artifacts were
nonempty, unexpired and tied to the tested commit. The standard matrix does
not rerun the specialized opt-in fixtures.
