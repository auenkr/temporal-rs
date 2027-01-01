# Required reader and service integration

`wip/combined-04196c8bd` starts at `04196c8bdcdf11b59ee4f5e84ddb48b212da3ae8`.
Tested commit `e934919d1139bf81f6fd9b5148d0f1a452fd1ee9` has tree
`ab0cdb6561afffd607e50b782fc6a9f8fc7d8180`. Commit 5d8c5a052 carries the
[previous evidence](combined-visibility-failback-integration.md).

All nine ranges were included. Git verified each base and focused checkout
as an ancestor of the corresponding tip. Frontend driver 0a7b040c3 pinned
0cffef67f. These focused source runs passed.

| Area | Range | Actions |
| --- | --- | --- |
| History | 519daf1fa..bb97de930 | [Cold](https://github.com/auenkr/temporal-rs/actions/runs/53058992515), [warm](https://github.com/auenkr/temporal-rs/actions/runs/53060062268) |
| Frontend | 094d265c4..60e04285e | [DescribeTaskQueue](https://github.com/auenkr/temporal-rs/actions/runs/53059942210) |
| Visibility | 68e11cb19..d9d7855bd | [Mapping rejection](https://github.com/auenkr/temporal-rs/actions/runs/53059557474) |
| Scheduler | aa06a305b..adfe8b409 | [Lease](https://github.com/auenkr/temporal-rs/actions/runs/53055639427) |
| SQL | 55b8661c7..8c80eda82 | [Recovery](https://github.com/auenkr/temporal-rs/actions/runs/53058875315) |
| Matching | 2fe6d2ecc..635a5290f | [Backlog](https://github.com/auenkr/temporal-rs/actions/runs/53055643200) |
| Archival | 8314b5a62..82d044d1b | [Cursors](https://github.com/auenkr/temporal-rs/actions/runs/53056767204) |
| Replication | 1b60a19f9..df3671c3a | [Tiered](https://github.com/auenkr/temporal-rs/actions/runs/53059832702) |
| Migration | f40556e91..85c173952 | [Commit orders](https://github.com/auenkr/temporal-rs/actions/runs/53055945310) |

[Required reader](history-reader-readiness.md) protection is opt-in for a Rust
sender with one canonical equal-shard single-lane reader. An unset
`TEMPORAL_HISTORY_REQUIRED_READER` preserves stock behavior. Only new shard
creation can seed the cursor. Missing durable evidence blocks protected
acquisition or reconnect. Stock Go and unconfigured senders remain exposed
to the [immediate cancellation skip](https://github.com/auenkr/temporal-rs/actions/runs/53054467701).
The strict failing controls remain manual with cancellation_stream off by default.
The merged relay keeps cancellation trace, tiered reports and loss instrumentation
separate. The S3 changes use the existing testdata overlay path. No unrelated
branch histories, later prototypes or preflight drivers were included.
CI, matrix, cache actions and reuse scripts are unchanged.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53061768586)
found four Rust formatting differences. Applying its patch reproduced the runner
tree. [Exact preflight](https://github.com/auenkr/temporal-rs/actions/runs/53062582262)
passed Go harness formatting, vet and tests, Rust formatting and strict locked
workspace Clippy across all targets.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/53063504851) passed
on attempt one, the sole run for this SHA at verification. Workspace checks,
both builds and eight lanes passed. The affected selector skipped as expected.
The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53063504851/job/164322735664)
confirmed 23 reports with 22 passing scenarios each. Both binaries and all eight
lane artifacts were nonempty, unexpired and matched the tested SHA. The standard
matrix does not repeat the specialized manual probes.
