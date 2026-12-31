# Archival recovery and cross-service integration

Branch `wip/combined-18702fd17` starts from `18702fd170ef96ef761c3c7bff769c143e7f152a`.
Tested commit `dc2dadf5541ed1e933f6a31993ab2cc712e882f9` has tree
`6e26ed0b1d8f8d6d1276c3716ea7703f9ed933a6`. Commit 48ca63610 carries the
[previous evidence](combined-retry-visibility-integration.md).

All eleven incremental ranges were included. Git confirmed each base and focused
source commit was an ancestor of its tip. The focused runs below succeeded.
The Frontend driver a2d0ff089 pinned a970e47eb in both live jobs. Source tips
also include follow-up documentation, runner formatting and trigger cleanup.
Unrelated branch history, later experiments and preflight drivers were excluded.

| Area | Range | Focused run |
| --- | --- | --- |
| S3 archival | e97b8f9e8..b15294a0a | [53048908316](https://github.com/auenkr/temporal-rs/actions/runs/53048908316) |
| Deployment | 80d843b9e..057b1175e | [53047555059](https://github.com/auenkr/temporal-rs/actions/runs/53047555059) |
| Scheduler | b3920007e..c8c42bfa4 | [53044307385](https://github.com/auenkr/temporal-rs/actions/runs/53044307385) |
| History rollback | e7ee9862d..519daf1fa | [53049496654](https://github.com/auenkr/temporal-rs/actions/runs/53049496654) |
| History resend | 59863e132..779ed5ce1 | [53049230318](https://github.com/auenkr/temporal-rs/actions/runs/53049230318) |
| Frontend | be0750d0d..c87044ae6 | [53049100853](https://github.com/auenkr/temporal-rs/actions/runs/53049100853) |
| Matching | 4312c8e0b..f960ebbe3 | [53045931916](https://github.com/auenkr/temporal-rs/actions/runs/53045931916) |
| Elasticsearch | 29cf46840..16aac5074 | [53048520308](https://github.com/auenkr/temporal-rs/actions/runs/53048520308) |
| SQL | 69d66fdf2..b880fd243 | [53049133862](https://github.com/auenkr/temporal-rs/actions/runs/53049133862) |
| Batch | ac5323a9b..a90e8d5c9 | [53049090527](https://github.com/auenkr/temporal-rs/actions/runs/53049090527) |
| Migration | 2a226432f..de91a65ea | [53049497472](https://github.com/auenkr/temporal-rs/actions/runs/53049497472) |

The [S3 retry fix](s3-history-parts.md) reads and validates existing objects
and advances by their actual batch counts. This prevents skipping an event at
a shifted boundary and requires GET access. The fixture used offline storage.
The merged relay keeps reverse loss and terminal observation independently gated.
Scheduler formatting conflicts retained the async claim checks. PostgreSQL
claims still require the eval feature, explicit selector and isolated loopback
database. CI, matrix, cache actions and reuse scripts are unchanged.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53051068323)
reported formatting changes in six Rust files. Applying the runner patch reproduced
its tree. [Exact checkout preflight](https://github.com/auenkr/temporal-rs/actions/runs/53051749483)
passed Go harness formatting, vet and tests, Rust formatting and strict locked
workspace Clippy across all targets.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53052508896) passed
on attempt one, the only CI run for this commit at verification. Workspace checks,
both builds and eight lanes passed. The affected selector skipped as expected.
The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53052508896/job/164288232493)
confirmed 23 reports with 22 passing scenarios each. Both binaries and eight lane
artifacts matched the commit and were nonempty and unexpired. The matrix does
not repeat the specialized focused experiments above.
